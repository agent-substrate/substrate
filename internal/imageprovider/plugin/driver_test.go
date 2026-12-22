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
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// errAny marks a test case that wants some error.
var errAny = errors.New("any error")

var testDiffIDs = []string{
	"sha256:1111111111111111111111111111111111111111111111111111111111111111",
	"sha256:2222222222222222222222222222222222222222222222222222222222222222",
}

// testAuthKey is the auth key of the holders the test helpers add.
// newTestDriver sets its credentials, testAuth, under both mount roots.
const testAuthKey = "example.com/app"

var testAuth = &client.AuthConfig{Username: "u", Password: "good"}

// digestOf returns the digest that staticResolver resolves ref to: the
// digest in a digest reference, and otherwise one derived from ref.
func digestOf(ref string) string {
	if _, digest, ok := strings.Cut(ref, "@"); ok {
		return digest
	}
	sum := sha256.Sum256([]byte(ref))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func staticResolver(diffIDs []string) ImageResolverFunc {
	return func(_ context.Context, ref string, _ authn.Keychain, _ *client.AuthConfig) (*ResolvedImage, error) {
		d := digestOf(ref)
		return &ResolvedImage{
			Digest:         d,
			ManifestDigest: d,
			Config:         &v1.Config{Entrypoint: []string{"/bin/agent"}},
			DiffIDs:        diffIDs,
			LayerDigests:   diffIDs,
		}, nil
	}
}

// newTestDriver returns a driver backed by a fake provider that mounts
// testDiffIDs and a fake mounter, serving two mount roots.
func newTestDriver(t *testing.T, opts ...Option) (*Driver, *fakeProvider) {
	t.Helper()
	return newTestDriverWithLayers(t, testDiffIDs, opts...)
}

func newTestDriverWithLayers(t *testing.T, diffIDs []string, opts ...Option) (*Driver, *fakeProvider) {
	t.Helper()
	fake := newFakeProvider(t, diffIDs)
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	if err := os.WriteFile(mountInfo, []byte("1 0 0:1 / / rw shared:1 - ext4 /dev/root rw\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	base := append(fake.options(),
		WithWorkDir(filepath.Join(dir, "work")),
		WithMountRoots(filepath.Join(dir, "root-a"), filepath.Join(dir, "root-b")),
		WithMountInfoFile(mountInfo),
		WithMounter(newFakeMounter()),
		WithImageResolver(staticResolver(diffIDs)),
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
	)
	opts = append(base, opts...)
	d, err := NewDriver("test-provider", opts...)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if err := d.prepareWorkDir(t.Context()); err != nil {
		t.Fatalf("prepareWorkDir: %v", err)
	}
	setCreds(t, d, rootA(d), testAuthKey, testAuth, 1)
	setCreds(t, d, rootB(d), testAuthKey, testAuth, 1)
	return d, fake
}

func nopLayerMounter(context.Context, *MountEnv) (*MountedLayers, error) {
	return &MountedLayers{}, nil
}

func setCreds(t *testing.T, d *Driver, mountRoot, authKey string, auth *client.AuthConfig, generation int64) {
	t.Helper()
	if _, err := d.SetCredentials(t.Context(), mountRoot, &client.SetCredentialsRequest{AuthKey: authKey, AuthConfig: auth, Generation: generation}); err != nil {
		t.Fatalf("SetCredentials(%s, %s): %v", mountRoot, authKey, err)
	}
}

// rootA and rootB return the mount roots of a driver from newTestDriver.
func rootA(d *Driver) string { return d.mountRoots[0] }
func rootB(d *Driver) string { return d.mountRoots[1] }

func mounts(d *Driver) *fakeMounter { return d.mounter.(*fakeMounter) }

func prepare(t *testing.T, d *Driver, ref, holderID string) *client.PrepareResult {
	t.Helper()
	return prepareIn(t, d, rootA(d), ref, holderID)
}

func prepareIn(t *testing.T, d *Driver, mountRoot, ref, holderID string) *client.PrepareResult {
	t.Helper()
	res, err := d.PrepareImage(t.Context(), mountRoot, &client.PrepareRequest{ImageRef: ref, HolderID: holderID, AuthKey: testAuthKey})
	if err != nil {
		t.Fatalf("PrepareImage(%s, %s): %v", mountRoot, ref, err)
	}
	return res
}

func release(t *testing.T, d *Driver, holderID string) {
	t.Helper()
	releaseIn(t, d, rootA(d), holderID)
}

func releaseIn(t *testing.T, d *Driver, mountRoot, holderID string) {
	t.Helper()
	if err := d.ReleaseImage(t.Context(), mountRoot, &client.ReleaseRequest{HolderID: holderID}); err != nil {
		t.Fatalf("ReleaseImage(%s, %s): %v", mountRoot, holderID, err)
	}
}

// holderCount returns the number of holders on the image ref resolves to.
func holderCount(d *Driver, ref string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.holderCountLocked(CanonicalImageRef(ref, digestOf(ref)))
}

// workDirOf returns the work dir of the image ref resolves to.
func workDirOf(d *Driver, ref string) string {
	return d.imageWorkDir(CanonicalImageRef(ref, digestOf(ref)))
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestDriverHolderLifecycle(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref = "us-central1-docker.pkg.dev/proj/repo/agent:v1"

	res := prepare(t, d, ref, "a")
	if res.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS || res.ImageDigest != digestOf(ref) || res.ProviderName != "test-provider" || res.Config.Entrypoint[0] != "/bin/agent" {
		t.Errorf("PrepareImage = %+v, want the resolved rootfs image", res)
	}
	if want := filepath.Join(rootA(d), "test-provider", SanitizePathKey(CanonicalImageRef(ref, digestOf(ref)))); res.Rootfs == nil || res.Rootfs.Dir != want {
		t.Errorf("Rootfs = %+v, want Dir %q", res.Rootfs, want)
	}
	if got, want := mounts(d).source(res.Rootfs.Dir), filepath.Join(workDirOf(d, ref), rootfsDir); got != want {
		t.Errorf("Rootfs is a bind mount of %q, want the overlay %q", got, want)
	}

	// A second holder reuses the mounted views, and a retry of it takes no
	// third holder.
	prepare(t, d, ref, "b")
	prepare(t, d, ref, "b")
	if views := snap.views(); views != 2 {
		t.Errorf("View calls = %d after warm prepares, want 2", views)
	}
	if got := holderCount(d, ref); got != 2 {
		t.Errorf("holders = %d, want 2", got)
	}

	release(t, d, "a")
	if got := snap.removed(); len(got) != 0 {
		t.Errorf("removed %v with one holder left, want nothing", got)
	}
	release(t, d, "b")
	if got := snap.removed(); len(got) != 2 {
		t.Errorf("removed %v after the last release, want both views", got)
	}
	if exists(workDirOf(d, ref)) {
		t.Errorf("image work dir still exists after the last release")
	}
	if got := mounts(d).mountPoints(); len(got) != 0 || exists(res.Rootfs.Dir) {
		t.Errorf("mounts %v and rootfs dir left after the last release, want none", got)
	}

	// Releasing a holder the driver does not hold does nothing.
	release(t, d, "b")
}

// References that resolve to one digest share one image.
func TestDriverSharesImagesByDigest(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const tag = "example.com/app:v1"
	byDigest := "example.com/app@" + digestOf(tag)

	resTag := prepare(t, d, tag, "a")
	resDigest := prepare(t, d, byDigest, "b")
	if resTag.Rootfs.Dir != resDigest.Rootfs.Dir {
		t.Errorf("Rootfs = %q and %q for one digest, want the same", resTag.Rootfs.Dir, resDigest.Rootfs.Dir)
	}
	if views := snap.views(); views != 2 {
		t.Errorf("View calls = %d for one digest, want 2", views)
	}
	release(t, d, "a")
	if mounts(d).source(resDigest.Rootfs.Dir) == "" {
		t.Error("image unmounted while a holder by digest holds it")
	}
	release(t, d, "b")
	if exists(workDirOf(d, tag)) {
		t.Error("image work dir still exists after the last release")
	}
}

// A tag resolves again once the driver removes its image.
func TestDriverResolvesAgainAfterEviction(t *testing.T) {
	var digest atomic.Value
	digest.Store(digestOf("v1"))
	d, _ := newTestDriver(t, WithIdleTTL(0), WithImageResolver(func(context.Context, string, authn.Keychain, *client.AuthConfig) (*ResolvedImage, error) {
		return &ResolvedImage{Digest: digest.Load().(string), Config: &v1.Config{}, DiffIDs: testDiffIDs, LayerDigests: testDiffIDs}, nil
	}))
	const ref = "example.com/app:latest"
	if res := prepare(t, d, ref, "a"); res.ImageDigest != digestOf("v1") {
		t.Fatalf("ImageDigest = %s, want %s", res.ImageDigest, digestOf("v1"))
	}
	// With a zero idle TTL, the release evicts the image.
	release(t, d, "a")
	d.mu.Lock()
	_, cached := d.resolvedMeta[ref]
	d.mu.Unlock()
	if cached {
		t.Error("the resolution of an evicted image is still cached")
	}

	digest.Store(digestOf("v2"))
	if res := prepare(t, d, ref, "b"); res.ImageDigest != digestOf("v2") {
		t.Errorf("ImageDigest after the tag moved = %s, want %s", res.ImageDigest, digestOf("v2"))
	}
}

// A failed preparation drops the resolution it cached, so a moved tag
// resolves again.
func TestDriverResolvesAgainAfterFailedPrepare(t *testing.T) {
	var digest atomic.Value
	digest.Store(digestOf("v1"))
	var fail atomic.Bool
	fail.Store(true)
	var fake *fakeProvider
	var d *Driver
	d, fake = newTestDriver(t,
		WithImageResolver(func(context.Context, string, authn.Keychain, *client.AuthConfig) (*ResolvedImage, error) {
			return &ResolvedImage{Digest: digest.Load().(string), Config: &v1.Config{}, DiffIDs: testDiffIDs, LayerDigests: testDiffIDs}, nil
		}),
		WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if fail.Load() {
				return nil, errors.New("mount failed")
			}
			return fake.mountLayers(ctx, env)
		}))
	const ref = "example.com/app:latest"
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey}); err == nil {
		t.Fatal("PrepareImage succeeded, want the mounter's error")
	}
	digest.Store(digestOf("v2"))
	fail.Store(false)
	if res := prepare(t, d, ref, "b"); res.ImageDigest != digestOf("v2") {
		t.Errorf("ImageDigest after the tag moved = %s, want %s", res.ImageDigest, digestOf("v2"))
	}
}

// The first call with an auth key under a mount root resolves the image
// with its credentials, so a key the registry rejects gets no cached image.
func TestDriverChecksAuthKeyOfCachedImage(t *testing.T) {
	var resolves atomic.Int32
	resolve := staticResolver(testDiffIDs)
	d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
		resolves.Add(1)
		if auth != nil && auth.Password == "bad" {
			return nil, errors.New("unauthorized")
		}
		return resolve(ctx, ref, keychain, auth)
	}))
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")
	prepare(t, d, ref, "b")
	if got := resolves.Load(); got != 1 {
		t.Errorf("resolves for one auth key = %d, want 1", got)
	}
	setCreds(t, d, rootA(d), "pod-c", &client.AuthConfig{Username: "u", Password: "bad"}, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "c", AuthKey: "pod-c"}); err == nil {
		t.Error("PrepareImage of a cached image with rejected credentials succeeded")
	}
	if got := holderCount(d, ref); got != 2 {
		t.Errorf("holders = %d, want 2", got)
	}
	prepareIn(t, d, rootB(d), ref, "d")
	if got := resolves.Load(); got != 3 {
		t.Errorf("resolves = %d, want 3: one per auth key under each mount root", got)
	}
}

// A call waiting for a preparation with other credentials retries with its
// own when that preparation fails.
func TestDriverFlightWaiterRetriesWithOwnAuth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t, WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if env.AuthConfig.Password == "bad" {
				<-block
				return nil, errors.New("unauthorized")
			}
			return fake.mountLayers(ctx, env)
		}))
		const ref = "example.com/app:v1"
		prep := func(holderID, password string) <-chan error {
			setCreds(t, d, rootA(d), "pod-"+holderID, &client.AuthConfig{Username: "u", Password: password}, 1)
			errc := make(chan error, 1)
			go func() {
				_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{
					ImageRef: ref,
					HolderID: holderID,
					AuthKey:  "pod-" + holderID,
				})
				errc <- err
			}()
			return errc
		}
		errA := prep("a", "bad")
		synctest.Wait()
		errB := prep("b", "good")
		synctest.Wait()
		close(block)
		if err := <-errA; err == nil {
			t.Error("PrepareImage with rejected credentials succeeded")
		}
		if err := <-errB; err != nil {
			t.Errorf("PrepareImage waiting for a failed preparation with other credentials = %v, want nil", err)
		}
	})
}

// A warm hit stats the layers without the driver lock, so a hanging mount
// does not block other calls.
func TestDriverWarmHitStatsWithoutLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hang atomic.Bool
		block := make(chan struct{})
		d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
			if hang.Load() {
				<-block
			}
			return os.Stat(name)
		}))
		const ref, other = "example.com/app:v1", "example.com/other:v1"
		prepare(t, d, ref, "a")
		prepare(t, d, other, "o")
		hang.Store(true)
		done := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey})
			done <- err
		}()
		synctest.Wait()
		release(t, d, "o")
		hang.Store(false)
		close(block)
		if err := <-done; err != nil {
			t.Errorf("PrepareImage = %v, want nil", err)
		}
	})
}

// After Close, ReleaseImage and PrepareImage fail with ErrClosed instead of
// resolving or tearing down through the closed snapshotter connection.
func TestDriverReleaseAfterClose(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	prepare(t, d, "example.com/app:v1", "a")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "b", AuthKey: testAuthKey}); !errors.Is(err, ErrClosed) {
		t.Errorf("PrepareImage after Close = %v, want ErrClosed", err)
	}
	if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "a"}); !errors.Is(err, ErrClosed) {
		t.Errorf("ReleaseImage after Close = %v, want ErrClosed", err)
	}
	if got := snap.removed(); len(got) != 0 {
		t.Errorf("removed %v after Close, want none", got)
	}
}

func TestDriverRootfs(t *testing.T) {
	for _, tc := range []struct {
		name         string
		diffIDs      []string
		wantOverlays int
	}{
		{name: "one layer", diffIDs: testDiffIDs[:1]},
		{name: "two layers", diffIDs: testDiffIDs, wantOverlays: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, snap := newTestDriverWithLayers(t, tc.diffIDs)
			const ref = "example.com/app:v1"
			res := prepare(t, d, ref, "a")

			chains := ComputeChainIDs(tc.diffIDs)
			want := snap.mountDirs[chains[0].ChainID]
			if len(chains) > 1 {
				want = filepath.Join(workDirOf(d, ref), rootfsDir)
				// overlayfs lists the top layer first.
				lower := "overlay:" + snap.mountDirs[chains[1].ChainID] + ":" + snap.mountDirs[chains[0].ChainID]
				if got := mounts(d).source(want); got != lower {
					t.Errorf("overlay = %q, want %q", got, lower)
				}
			}
			if got := mounts(d).source(res.Rootfs.Dir); got != want {
				t.Errorf("Rootfs is a bind mount of %q, want %q", got, want)
			}
			if got := mounts(d).overlayCount(); got != tc.wantOverlays {
				t.Errorf("overlays = %d, want %d", got, tc.wantOverlays)
			}
		})
	}
}

// Each mount root gets its own bind mount of the image, and its own holder
// IDs.
func TestDriverMountRoots(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref, other = "example.com/app:v1", "example.com/other:v1"
	resA := prepareIn(t, d, rootA(d), ref, "x")
	resB := prepareIn(t, d, rootB(d), ref, "y")
	if views := snap.views(); views != 2 {
		t.Errorf("View calls = %d for one image under two roots, want 2", views)
	}
	if !strings.HasPrefix(resB.Rootfs.Dir, rootB(d)+"/") || mounts(d).source(resB.Rootfs.Dir) != mounts(d).source(resA.Rootfs.Dir) {
		t.Errorf("Rootfs under root B = %q, want a bind mount of the same rootfs under %s", resB.Rootfs.Dir, rootB(d))
	}

	// Holder IDs are per mount root.
	prepareIn(t, d, rootB(d), other, "x")
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: other, HolderID: "x", AuthKey: testAuthKey}); !errors.Is(err, ErrHolderConflict) {
		t.Errorf("PrepareImage of another image with a holder under the same root = %v, want ErrHolderConflict", err)
	}
	if _, err := d.PrepareImage(t.Context(), "/not/served", &client.PrepareRequest{ImageRef: ref, HolderID: "z", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
		t.Errorf("PrepareImage under a root the driver does not serve = %v, want ErrNotSupported", err)
	}
	if _, err := d.SetCredentials(t.Context(), "/not/served", &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: testAuth, Generation: 2}); !errors.Is(err, client.ErrNotSupported) {
		t.Errorf("SetCredentials under a root the driver does not serve = %v, want ErrNotSupported", err)
	}

	// The last release under a root unmounts the image from it only.
	releaseIn(t, d, rootB(d), "y")
	if mounts(d).source(resB.Rootfs.Dir) != "" || exists(resB.Rootfs.Dir) {
		t.Error("image still mounted under root B after its last holder there was released")
	}
	if mounts(d).source(resA.Rootfs.Dir) == "" || !exists(workDirOf(d, ref)) {
		t.Error("image unmounted from root A while it has a holder")
	}
	releaseIn(t, d, rootA(d), "x")
	if mounts(d).source(resA.Rootfs.Dir) != "" || exists(workDirOf(d, ref)) {
		t.Error("image still mounted after its last holder was released")
	}
}

func TestDriverHolderErrors(t *testing.T) {
	d, _ := newTestDriver(t)
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")

	for _, tc := range []struct {
		name    string
		req     *client.PrepareRequest
		wantErr error
	}{
		{name: "another image", req: &client.PrepareRequest{ImageRef: "example.com/other:v1", HolderID: "a", AuthKey: testAuthKey}, wantErr: ErrHolderConflict},
		{name: "another auth key", req: &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "other"}, wantErr: ErrHolderConflict},
		{name: "another form on existing holder", req: &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm(99), HolderID: "a", AuthKey: testAuthKey}, wantErr: ErrHolderConflict},
		{name: "unsupported form on new holder", req: &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm(99), HolderID: "b", AuthKey: testAuthKey}, wantErr: client.ErrNotSupported},
		{name: "auth key without credentials", req: &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: "unset"}, wantErr: client.ErrCredentialsRequired},
		{name: "no holder ID", req: &client.PrepareRequest{ImageRef: ref, AuthKey: testAuthKey}},
	} {
		_, err := d.PrepareImage(t.Context(), rootA(d), tc.req)
		if err == nil || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) {
			t.Errorf("PrepareImage with %s = %v, want error %v", tc.name, err, tc.wantErr)
		}
	}
	if got := holderCount(d, ref); got != 1 {
		t.Errorf("holders = %d after the failed calls, want 1", got)
	}
	release(t, d, "a")
	if got := holderCount(d, ref); got != 0 {
		t.Errorf("holders = %d after the release, want 0", got)
	}
}

// Preparing an image again binds it under every mount root with a holder on
// it.
func TestDriverRepreparesForEveryMountRoot(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	prepareIn(t, d, rootA(d), ref, "a")
	resB := prepareIn(t, d, rootB(d), ref, "b")
	if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
		t.Fatal(err)
	}
	prepareIn(t, d, rootA(d), ref, "a2")
	if got, want := mounts(d).source(resB.Rootfs.Dir), filepath.Join(workDirOf(d, ref), rootfsDir); got != want {
		t.Errorf("rootfs under root B is a bind mount of %q, want %q", got, want)
	}
	if got, want := imageRoots(t, d, ref), []string{rootA(d), rootB(d)}; !slices.Equal(got, want) {
		t.Errorf("image.json mount roots = %v, want %v", got, want)
	}
}

func TestNewDriverMountRoots(t *testing.T) {
	for _, tc := range []struct {
		name    string
		roots   []string
		wantErr bool
	}{
		{name: "none", wantErr: true},
		{name: "one", roots: []string{"/var/lib/ate/image-provider"}},
		{name: "two", roots: []string{"/var/lib/ate/image-provider", "/var/lib/ray/images"}},
		{name: "relative", roots: []string{"var/lib/ate/image-provider"}, wantErr: true},
		{name: "not clean", roots: []string{"/var/lib/ate/image-provider/"}, wantErr: true},
		{name: "one of two not clean", roots: []string{"/var/lib/ate/image-provider", "/var/lib/../ray"}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := NewDriver("test-provider", WithWorkDir(t.TempDir()),
				WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED), WithMountRoots(tc.roots...), WithLayerMounter(nopLayerMounter))
			if err == nil {
				_ = d.Close()
			}
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("NewDriver error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestNewDriverCredentialGracePeriod(t *testing.T) {
	for _, grace := range []time.Duration{0, -time.Second} {
		d, err := NewDriver("test-provider", WithWorkDir(t.TempDir()), WithMountRoots("/var/lib/ate/image-provider"), WithLayerMounter(nopLayerMounter), WithCredentialGracePeriod(grace))
		if err == nil {
			_ = d.Close()
			t.Errorf("NewDriver with credential grace period %s succeeded, want error", grace)
		}
	}
}

func TestDriverSetCredentials(t *testing.T) {
	d, _ := newTestDriver(t)
	auth := &client.AuthConfig{Username: "u", Password: "p"}
	for _, tc := range []struct {
		name      string
		mountRoot string
		req       *client.SetCredentialsRequest
		wantErr   error
	}{
		{name: "no mount root", req: &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: auth, Generation: 1}, wantErr: errAny},
		{name: "no auth key", mountRoot: rootA(d), req: &client.SetCredentialsRequest{AuthConfig: auth, Generation: 1}, wantErr: errAny},
		{name: "no credentials", mountRoot: rootA(d), req: &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{ServerAddress: "example.com"}, Generation: 1}, wantErr: errAny},
		{name: "zero generation", mountRoot: rootA(d), req: &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: auth}, wantErr: errAny},
		{name: "mount root not served", mountRoot: "/not/served", req: &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: auth, Generation: 1}, wantErr: client.ErrNotSupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := d.SetCredentials(t.Context(), tc.mountRoot, tc.req)
			if tc.wantErr == errAny {
				if err == nil {
					t.Fatal("SetCredentials succeeded, want error")
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("SetCredentials error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestNewDriverAuthRefresh(t *testing.T) {
	hook := WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil })
	for _, tc := range []struct {
		name    string
		opts    []Option
		wantErr bool
	}{
		{name: "unset", wantErr: true},
		{name: "not needed", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)}},
		{name: "required with a hook", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED), hook}},
		{name: "required without a hook", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED)}, wantErr: true},
		{name: "self renewal", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED), hook, WithSelfRenewal(time.Minute)}},
		{name: "self renewal with required", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED), hook, WithSelfRenewal(time.Minute)}, wantErr: true},
		{name: "self renewal without a hook", opts: []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED), WithSelfRenewal(time.Minute)}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := NewDriver("test-provider", append([]Option{WithWorkDir(t.TempDir()), WithMountRoots("/var/lib/ate/image-provider"), WithLayerMounter(nopLayerMounter)}, tc.opts...)...)
			if err == nil {
				_ = d.Close()
			}
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("NewDriver error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// The driver keeps the credentials with the highest generation, and reads
// images with them.
func TestDriverSetCredentialsGeneration(t *testing.T) {
	var got []string
	resolve := staticResolver(testDiffIDs)
	d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
		got = append(got, auth.Password)
		return resolve(ctx, ref, keychain, auth)
	}))
	set := func(password string, generation int64) int64 {
		res, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u", Password: password}, Generation: generation})
		if err != nil {
			t.Fatalf("SetCredentials(%s, %d): %v", password, generation, err)
		}
		return res.Generation
	}
	if g := set("first", 10); g != 10 {
		t.Errorf("generation = %d, want 10", g)
	}
	if g := set("older", 5); g != 10 {
		t.Errorf("generation after an older write = %d, want 10", g)
	}
	if g := set("same", 10); g != 10 {
		t.Errorf("generation after an equal write = %d, want 10", g)
	}
	if g := set("newer", 20); g != 20 {
		t.Errorf("generation after a newer write = %d, want 20", g)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a", AuthKey: "k"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if want := []string{"newer"}; !slices.Equal(got, want) {
		t.Errorf("resolved with passwords %q, want %q", got, want)
	}
}

func TestDriverPrepareImageCredentials(t *testing.T) {
	const ref = "example.com/app:v1"
	unauthorized := &transport.Error{StatusCode: http.StatusUnauthorized}
	for _, tc := range []struct {
		name string
		// authKey is the holder's auth key. Only "k" has credentials.
		authKey     string
		resolveErr  error
		wantErr     error
		wantResolve bool
		wantAuth    *client.AuthConfig
	}{
		{name: "credentials", authKey: "k", wantResolve: true, wantAuth: testAuth},
		{name: "anonymous", authKey: "", wantResolve: true},
		// No credentials to reject, so the caller pulls the image.
		{name: "anonymous unauthorized", authKey: "", resolveErr: unauthorized, wantErr: client.ErrNotSupported, wantResolve: true},
		{name: "no credentials", authKey: "unset", wantErr: client.ErrCredentialsRequired},
		{name: "rejected", authKey: "k", resolveErr: unauthorized, wantErr: client.ErrCredentialsRejected, wantResolve: true, wantAuth: testAuth},
		{name: "forbidden", authKey: "k", resolveErr: &transport.Error{StatusCode: http.StatusForbidden}, wantErr: client.ErrCredentialsRejected, wantResolve: true, wantAuth: testAuth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved := false
			var gotAuth *client.AuthConfig
			resolve := staticResolver(testDiffIDs)
			d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
				resolved, gotAuth = true, auth
				if tc.resolveErr != nil {
					return nil, fmt.Errorf("fetching image: %w", tc.resolveErr)
				}
				return resolve(ctx, ref, keychain, auth)
			}))
			setCreds(t, d, rootA(d), "k", testAuth, 1)
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: tc.authKey})
			if tc.wantErr == nil && err != nil {
				t.Fatalf("PrepareImage: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("PrepareImage error = %v, want %v", err, tc.wantErr)
			}
			if resolved != tc.wantResolve {
				t.Errorf("resolved = %v, want %v", resolved, tc.wantResolve)
			}
			if !reflect.DeepEqual(gotAuth, tc.wantAuth) {
				t.Errorf("resolved with %+v, want %+v", gotAuth, tc.wantAuth)
			}
			if wantHolders := 0; tc.wantErr == nil {
				wantHolders = 1
				if got := holderCount(d, ref); got != wantHolders {
					t.Errorf("holders = %d, want %d", got, wantHolders)
				}
			} else if got := holderCount(d, ref); got != wantHolders {
				t.Errorf("holders after error = %d, want %d", got, wantHolders)
			}
		})
	}
}

// A cold preparation mounts with the credentials that a SetCredentials
// during its resolution set, since that call found no holder to give them to.
func TestDriverColdPrepareUsesNewestCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		resolve := staticResolver(testDiffIDs)
		var mounted string
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t,
			WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
				<-block
				return resolve(ctx, ref, keychain, auth)
			}),
			WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
				mounted = env.AuthConfig.Password
				return fake.mountLayers(ctx, env)
			}))
		errc := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a", AuthKey: testAuthKey})
			errc <- err
		}()
		synctest.Wait()
		setCreds(t, d, rootA(d), testAuthKey, &client.AuthConfig{Username: "u", Password: "newer"}, 2)
		close(block)
		if err := <-errc; err != nil {
			t.Fatalf("PrepareImage: %v", err)
		}
		if mounted != "newer" {
			t.Errorf("mounted with password %q, want the newer credentials", mounted)
		}
	})
}

// Credentials stay while a holder uses them, and for the grace period after
// the last SetCredentials or removal of a holder.
func TestDriverDropsUnusedCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithCredentialGracePeriod(5*time.Minute))
		const ref = "example.com/app:v1"
		prep := func(holderID string) error {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: holderID, AuthKey: "k"})
			return err
		}
		setCreds(t, d, rootA(d), "k", testAuth, 1)
		time.Sleep(4 * time.Minute)
		if err := prep("a"); err != nil {
			t.Fatalf("PrepareImage within the grace period: %v", err)
		}
		// A holder keeps the credentials past the grace period.
		time.Sleep(time.Hour)
		if err := prep("b"); err != nil {
			t.Fatalf("PrepareImage while a holder uses the credentials: %v", err)
		}
		release(t, d, "a")
		release(t, d, "b")
		time.Sleep(4 * time.Minute)
		if err := prep("c"); err != nil {
			t.Fatalf("PrepareImage within the grace period after the last release: %v", err)
		}
		release(t, d, "c")
		time.Sleep(5 * time.Minute)
		if err := prep("d"); !errors.Is(err, client.ErrCredentialsRequired) {
			t.Errorf("PrepareImage after the grace period = %v, want ErrCredentialsRequired", err)
		}
		// Credentials under another mount root are separate.
		if _, err := d.PrepareImage(t.Context(), rootB(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "k"}); !errors.Is(err, client.ErrCredentialsRequired) {
			t.Errorf("PrepareImage under another mount root = %v, want ErrCredentialsRequired", err)
		}
	})
}

// A retried PrepareImage keeps the higher sequence of the holder.
func TestDriverKeepsHighestSequence(t *testing.T) {
	d, _ := newTestDriver(t)
	const ref = "example.com/app:v1"
	for _, seq := range []int64{5, 3, 7, 6} {
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey, Sequence: seq}); err != nil {
			t.Fatalf("PrepareImage(sequence %d): %v", seq, err)
		}
	}
	d.mu.Lock()
	got := d.holders[holderKey{mountRoot: rootA(d), holderID: "a"}].sequence
	d.mu.Unlock()
	if got != 7 {
		t.Errorf("holder sequence = %d, want 7", got)
	}
}

// pushCall is one call of an AuthRefreshHookFunc.
type pushCall struct {
	imageRef string
	auth     client.AuthConfig
}

// refreshRecorder is an AuthRefreshHookFunc that records its calls.
type refreshRecorder struct {
	mu    sync.Mutex
	err   error
	calls map[string]pushCall
}

func (r *refreshRecorder) hook(_ context.Context, canonicalRef, imageRef string, auth *client.AuthConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls == nil {
		r.calls = make(map[string]pushCall)
	}
	r.calls[canonicalRef] = pushCall{imageRef: imageRef, auth: *auth}
	return r.err
}

func (r *refreshRecorder) setErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

// take returns the calls since the last take, by canonical reference.
func (r *refreshRecorder) take() map[string]pushCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

// SetCredentials gives the hook the held credentials for every image with a
// holder with the auth key under the mount root.
func TestDriverSetCredentialsPushes(t *testing.T) {
	rec := &refreshRecorder{}
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook))
	const app, other, unrelated = "example.com/app:v1", "example.com/other:v1", "example.com/unrelated:v1"
	prepare(t, d, app, "a")
	prepare(t, d, other, "b")
	setCreds(t, d, rootA(d), "unrelated", testAuth, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: unrelated, HolderID: "c", AuthKey: "unrelated"}); err != nil {
		t.Fatal(err)
	}
	rec.take()
	set := func(password string, generation int64) (*client.SetCredentialsResult, error) {
		return d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: &client.AuthConfig{Username: "u", Password: password}, Generation: generation})
	}
	wantPushed := func(password string) {
		t.Helper()
		calls := rec.take()
		if len(calls) != 2 {
			t.Errorf("hook calls = %v, want the two images with the auth key", calls)
		}
		for _, ref := range []string{app, other} {
			if c, ok := calls[CanonicalImageRef(ref, digestOf(ref))]; !ok || c.imageRef != ref || c.auth.Password != password {
				t.Errorf("hook got %+v for %s, want the image and password %q", c, ref, password)
			}
		}
	}

	res, err := set("fresh", 2)
	if err != nil || res.Generation != 2 || res.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Fatalf("SetCredentials = %+v, %v; want generation 2 and AUTH_REFRESH_REQUIRED", res, err)
	}
	wantPushed("fresh")

	// An older generation changes nothing.
	if res, err := set("older", 1); err != nil || res.Generation != 2 {
		t.Errorf("SetCredentials with an older generation = %+v, %v; want generation 2", res, err)
	}
	if calls := rec.take(); len(calls) != 0 {
		t.Errorf("hook calls for an older generation = %v, want none", calls)
	}
	// An equal generation gives the hook the held credentials again.
	if _, err := set("ignored", 2); err != nil {
		t.Fatal(err)
	}
	wantPushed("fresh")

	// A failing hook keeps the credentials and lists the auth key.
	rec.setErr(errors.New("writing credentials failed"))
	if _, err := set("newer", 3); !errors.Is(err, ErrUnavailable) {
		t.Errorf("SetCredentials with a failing hook = %v, want ErrUnavailable", err)
	}
	if got, want := authKeysNeeding(d), []string{rootA(d) + " " + testAuthKey}; !slices.Equal(got, want) {
		t.Errorf("auth keys needing credentials = %q, want %q", got, want)
	}
	rec.setErr(nil)
	rec.take()
	if _, err := set("ignored", 3); err != nil {
		t.Fatalf("retried SetCredentials: %v", err)
	}
	wantPushed("newer")
	if got := authKeysNeeding(d); len(got) != 0 {
		t.Errorf("auth keys needing credentials after a retry = %q, want none", got)
	}

	// Without holders the credentials stay, and need no refresh.
	release(t, d, "a")
	release(t, d, "b")
	if res, err := set("later", 4); err != nil || res.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		t.Errorf("SetCredentials without holders = %+v, %v; want AUTH_REFRESH_NOT_NEEDED", res, err)
	}
	if calls := rec.take(); len(calls) != 0 {
		t.Errorf("hook calls without holders = %v, want none", calls)
	}
	if d.hasHolder(rootA(d), "a") || d.hasHolder(rootA(d), "b") {
		t.Error("SetCredentials added a holder")
	}
}

// authKeysNeeding returns auth keys needing credentials across all configured
// mount roots as "mountRoot authKey", sorted.
func authKeysNeeding(d *Driver) []string {
	var out []string
	roots := slices.Clone(d.mountRoots)
	slices.Sort(roots)
	for _, r := range roots {
		for _, k := range d.AuthKeysNeedingCredentialsFor(r) {
			out = append(out, r+" "+k)
		}
	}
	return out
}

// A same-repository image that holders with several auth keys share gets the
// credentials with the highest generation, with the reference of a holder with
// them.
func TestDriverSetCredentialsUsesNewestKey(t *testing.T) {
	rec := &refreshRecorder{}
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook))
	const tag = "example.com/app:v1"
	sameRepo := "example.com/app@" + digestOf(tag)
	prepare(t, d, tag, "a")
	setCreds(t, d, rootA(d), "other", testAuth, 5)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: sameRepo, HolderID: "b", AuthKey: "other"}); err != nil {
		t.Fatal(err)
	}
	rec.take()

	for _, tc := range []struct {
		authKey    string
		generation int64
		wantRef    string
	}{
		// "other" has a higher generation, so the image keeps its
		// credentials.
		{authKey: testAuthKey, generation: 2},
		{authKey: "other", generation: 6, wantRef: sameRepo},
		{authKey: testAuthKey, generation: 7, wantRef: tag},
	} {
		setCreds(t, d, rootA(d), tc.authKey, testAuth, tc.generation)
		calls := rec.take()
		if tc.wantRef == "" {
			if len(calls) != 0 {
				t.Errorf("SetCredentials(%s, %d) hook calls = %v, want none", tc.authKey, tc.generation, calls)
			}
			continue
		}
		if c, ok := calls[CanonicalImageRef(tc.wantRef, digestOf(tag))]; len(calls) != 1 || !ok || c.imageRef != tc.wantRef {
			t.Errorf("SetCredentials(%s, %d) hook calls = %v, want one for %s", tc.authKey, tc.generation, calls, tc.wantRef)
		}
	}
}

// When the provider did not take the newest credentials of an image, other
// auth keys holding it can still give it theirs.
func TestDriverSetCredentialsSkipsFailedKey(t *testing.T) {
	rec := &refreshRecorder{}
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook))
	const tag = "example.com/app:v1"
	sameRepo := "example.com/app@" + digestOf(tag)
	prepare(t, d, tag, "a")
	setCreds(t, d, rootA(d), "other", testAuth, 5)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: sameRepo, HolderID: "b", AuthKey: "other"}); err != nil {
		t.Fatal(err)
	}
	rec.setErr(errors.New("writing credentials failed"))
	if _, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: "other", AuthConfig: testAuth, Generation: 6}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("SetCredentials with a failing hook = %v, want ErrUnavailable", err)
	}
	rec.setErr(nil)
	rec.take()
	setCreds(t, d, rootA(d), testAuthKey, testAuth, 2)
	if c, ok := rec.take()[CanonicalImageRef(tag, digestOf(tag))]; !ok || c.imageRef != tag {
		t.Errorf("hook calls after the newest key failed: got %+v, want one for %s", c, tag)
	}
}

// PrepareImage never gives the hook credentials, so it does not change the
// credentials of a mounted image.
func TestDriverPrepareKeepsAuth(t *testing.T) {
	rec := &refreshRecorder{}
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook))
	const app, other = "example.com/app:v1", "example.com/other:v1"
	prepare(t, d, app, "a")
	setCreds(t, d, rootA(d), testAuthKey, &client.AuthConfig{Username: "u", Password: "fresh"}, 2)
	rec.take()
	prepare(t, d, other, "b")
	prepare(t, d, app, "c")
	if calls := rec.take(); len(calls) != 0 {
		t.Errorf("hook calls after PrepareImage = %v, want none", calls)
	}
}

// A rejected credential is listed until the client sets new ones.
func TestDriverListsRejectedCredentials(t *testing.T) {
	rec := &refreshRecorder{}
	reject := atomic.Bool{}
	resolve := staticResolver(testDiffIDs)
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook),
		WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
			if reject.Load() {
				return nil, &transport.Error{StatusCode: http.StatusUnauthorized}
			}
			return resolve(ctx, ref, keychain, auth)
		}))
	prepare(t, d, "example.com/app:v1", "a")
	reject.Store(true)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/other:v1", HolderID: "b", AuthKey: testAuthKey}); !errors.Is(err, client.ErrCredentialsRejected) {
		t.Fatalf("PrepareImage = %v, want ErrCredentialsRejected", err)
	}
	if got, want := authKeysNeeding(d), []string{rootA(d) + " " + testAuthKey}; !slices.Equal(got, want) {
		t.Errorf("auth keys needing credentials = %q, want %q", got, want)
	}
	setCreds(t, d, rootA(d), testAuthKey, testAuth, 2)
	if got := authKeysNeeding(d); len(got) != 0 {
		t.Errorf("auth keys needing credentials after SetCredentials = %q, want none", got)
	}
}

func TestDriverIdleTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, snap := newTestDriver(t, WithIdleTTL(time.Minute))
		const ref = "example.com/app:v1"

		prepare(t, d, ref, "a")
		release(t, d, "a")
		time.Sleep(30 * time.Second)
		if !exists(workDirOf(d, ref)) {
			t.Fatal("image unmounted before the idle TTL")
		}

		// A new holder within the TTL reuses the image and stops the timer.
		prepare(t, d, ref, "b")
		time.Sleep(2 * time.Minute)
		if !exists(workDirOf(d, ref)) {
			t.Fatal("held image unmounted")
		}

		release(t, d, "b")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if exists(workDirOf(d, ref)) {
			t.Error("image still mounted after the idle TTL")
		}
		if got := snap.removed(); len(got) != 2 {
			t.Errorf("removed %v after the idle TTL, want both views", got)
		}
	})
}

func TestDriverCoalescesConcurrentPrepares(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		var calls atomic.Int32
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t, WithIdleTTL(0), WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			calls.Add(1)
			<-block
			return fake.mountLayers(ctx, env)
		}))
		const ref = "example.com/app:v1"

		const n = 5
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() { prepare(t, d, ref, fmt.Sprint(i)) })
		}
		// One call is in the mounter and the others wait for it.
		synctest.Wait()
		close(block)
		wg.Wait()

		if got := calls.Load(); got != 1 {
			t.Errorf("mounter ran %d times, want 1", got)
		}
		if got := holderCount(d, ref); got != n {
			t.Errorf("holders = %d, want %d", got, n)
		}
	})
}

func TestDriverPrepareRollsBack(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mounter          func(fake *fakeProvider) LayerMounterFunc
		decline          bool
		bindErr          error
		wantNotSupported bool
		wantRemoved      []string
	}{
		{
			name:             "provider declines",
			decline:          true,
			wantNotSupported: true,
		},
		{
			name: "mounter error skips CleanupHook and OnAbort",
			mounter: func(fake *fakeProvider) LayerMounterFunc {
				return func(context.Context, *MountEnv) (*MountedLayers, error) {
					return &MountedLayers{
						ProviderState: json.RawMessage(`["view"]`),
						OnAbort: func(context.Context) {
							fake.mu.Lock()
							fake.cleaned = append(fake.cleaned, "aborted")
							fake.mu.Unlock()
						},
					}, errors.New("boom")
				}
			},
			wantRemoved: []string{},
		},
		{
			name: "post-mounter failure runs CleanupHook before OnAbort",
			mounter: func(fake *fakeProvider) LayerMounterFunc {
				return func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
					m, err := fake.mountLayers(ctx, env)
					if err != nil {
						return nil, err
					}
					m.ProviderState = json.RawMessage(`["view"]`)
					m.OnAbort = func(context.Context) {
						fake.mu.Lock()
						fake.cleaned = append(fake.cleaned, "c1", "c0")
						fake.mu.Unlock()
					}
					return m, nil
				}
			},
			bindErr:     errors.New("permission denied"),
			wantRemoved: []string{"view", "c1", "c0"},
		},
		{
			name: "mount not listable",
			mounter: func(*fakeProvider) LayerMounterFunc {
				return func(context.Context, *MountEnv) (*MountedLayers, error) {
					return &MountedLayers{
						MountDirs:     []string{"/does/not/exist"},
						ProviderState: json.RawMessage(`["view"]`),
					}, nil
				}
			},
			wantRemoved: []string{"view"},
		},
		{
			name: "invalid provider state JSON",
			mounter: func(fake *fakeProvider) LayerMounterFunc {
				return func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
					m, err := fake.mountLayers(ctx, env)
					if err != nil {
						return nil, err
					}
					m.ProviderState = json.RawMessage(`not-json`)
					m.OnAbort = func(context.Context) {
						fake.mu.Lock()
						fake.cleaned = append(fake.cleaned, "aborted")
						fake.mu.Unlock()
					}
					return m, nil
				}
			},
			wantRemoved: []string{"aborted"},
		},
		{
			name:    "bind mount fails",
			bindErr: errors.New("permission denied"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var snap *fakeProvider
				opts := []Option{WithListableTimeout(time.Second)}
				if tc.mounter != nil {
					opts = append(opts, WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
						return tc.mounter(snap)(ctx, env)
					}))
				}
				var d *Driver
				d, snap = newTestDriver(t, opts...)
				snap.declinePrep = tc.decline
				mounts(d).bindErr = tc.bindErr
				const ref = "example.com/app:v1"

				_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey})
				if err == nil {
					t.Fatal("PrepareImage succeeded, want error")
				}
				if got := holderCount(d, ref); got != 0 {
					t.Errorf("holders = %d after a failed prepare, want 0", got)
				}
				if got := errors.Is(err, client.ErrNotSupported); got != tc.wantNotSupported {
					t.Errorf("errors.Is(%v, ErrNotSupported) = %v, want %v", err, got, tc.wantNotSupported)
				}
				if tc.wantRemoved != nil && !slices.Equal(snap.removed(), tc.wantRemoved) {
					t.Errorf("removed %v, want %v", snap.removed(), tc.wantRemoved)
				}
				if exists(workDirOf(d, ref)) {
					t.Error("image work dir left behind")
				}
				if got := mounts(d).mountPoints(); len(got) != 0 {
					t.Errorf("mounts %v left behind", got)
				}
			})
		})
	}
}

func TestDriverRepreparesMissingLayers(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"

	prepare(t, d, ref, "a")
	// The layer mount is gone, for example after a node cleanup.
	if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
		t.Fatal(err)
	}
	res2 := prepare(t, d, ref, "b")
	if views := snap.views(); views != 4 {
		t.Errorf("View calls = %d, want 4 after preparing again", views)
	}
	if mounts(d).source(res2.Rootfs.Dir) == "" || mounts(d).overlayCount() != 2 {
		t.Errorf("image not mounted again after preparing it again, mounts %v", mounts(d).mountPoints())
	}
	if got := holderCount(d, ref); got != 2 {
		t.Errorf("holders = %d, want 2", got)
	}
}

// An image whose layers vanished and whose preparation again fails is gone.
func TestDriverFailedReprepareForgetsImage(t *testing.T) {
	var calls atomic.Int32
	var snap *fakeProvider
	var d *Driver
	d, snap = newTestDriver(t, WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
		if calls.Add(1) > 1 {
			return nil, errors.New("boom")
		}
		return snap.mountLayers(ctx, env)
	}))
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")
	if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); err == nil {
		t.Fatal("PrepareImage succeeded, want error")
	}
	d.mu.Lock()
	images := len(d.images)
	d.mu.Unlock()
	if images != 0 || exists(workDirOf(d, ref)) {
		t.Errorf("driver keeps %d images and work dir %v after the failed preparation, want none", images, exists(workDirOf(d, ref)))
	}
	release(t, d, "a")
}

// An image whose unbind failed on its last release is still evicted after
// the idle TTL, and its teardown unmounts what the unbind left.
func TestDriverEvictsAfterFailedUnbind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithIdleTTL(time.Minute))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "a")
		mounts(d).mu.Lock()
		mounts(d).unmountErr = errors.New("device busy")
		mounts(d).mu.Unlock()
		release(t, d, "a")
		mounts(d).mu.Lock()
		mounts(d).unmountErr = nil
		mounts(d).mu.Unlock()

		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if got := mounts(d).mountPoints(); len(got) != 0 || exists(workDirOf(d, ref)) {
			t.Errorf("mounts %v and work dir left after the idle TTL, want none", got)
		}
	})
}

// Rotating or expiring credentials invalidates cached registry access checks
// even when another holder keeps the image mounted.
func TestDriverRechecksRotatedCredentials(t *testing.T) {
	resolve := staticResolver(testDiffIDs)
	d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
		if auth != nil && auth.Password == "revoked" {
			return nil, &transport.Error{StatusCode: http.StatusUnauthorized}
		}
		return resolve(ctx, ref, keychain, auth)
	}))
	const ref = "example.com/private:v1"
	setCreds(t, d, rootA(d), "tenant-a", &client.AuthConfig{Username: "a", Password: "good"}, 1)
	setCreds(t, d, rootA(d), "tenant-b", &client.AuthConfig{Username: "b", Password: "good"}, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a1", AuthKey: "tenant-a"}); err != nil {
		t.Fatalf("PrepareImage tenant-a: %v", err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b1", AuthKey: "tenant-b"}); err != nil {
		t.Fatalf("PrepareImage tenant-b: %v", err)
	}
	// Replace tenant-a credentials with revoked ones while tenant-b keeps the image mounted.
	setCreds(t, d, rootA(d), "tenant-a", &client.AuthConfig{Username: "a", Password: "revoked"}, 2)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a2", AuthKey: "tenant-a"}); !errors.Is(err, client.ErrCredentialsRejected) {
		t.Errorf("PrepareImage after rotating to revoked creds = %v, want ErrCredentialsRejected", err)
	}
}

// When a tag moves to a new digest while the old digest is still mounted, a
// caller that resolves the new digest gets the new digest rather than the
// stale cached one.
func TestDriverResolveDoesNotReturnStaleDigest(t *testing.T) {
	var cur atomic.Value
	cur.Store(digestOf("v1"))
	d, _ := newTestDriver(t, WithImageResolver(func(_ context.Context, _ string, _ authn.Keychain, _ *client.AuthConfig) (*ResolvedImage, error) {
		return &ResolvedImage{Digest: cur.Load().(string), Config: &v1.Config{Entrypoint: []string{"/bin/agent"}}, DiffIDs: testDiffIDs, LayerDigests: testDiffIDs}, nil
	}))
	const ref = "example.com/app:latest"
	res1 := prepare(t, d, ref, "a")
	if res1.ImageDigest != digestOf("v1") {
		t.Fatalf("first ImageDigest = %s, want v1", res1.ImageDigest)
	}
	cur.Store(digestOf("v2"))
	setCreds(t, d, rootA(d), "other", testAuth, 1)
	res2, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: "other"})
	if err != nil {
		t.Fatalf("PrepareImage after tag move: %v", err)
	}
	if res2.ImageDigest != digestOf("v2") {
		t.Errorf("second ImageDigest = %s, want %s", res2.ImageDigest, digestOf("v2"))
	}
}

// Credential-specific ErrCredentialsNotSupported fails only that caller;
// concurrent waiters with other credentials retry with their own.
func TestDriverFlightWaiterRetriesOnCredentialsNotSupported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t, WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if env.AuthConfig != nil && env.AuthConfig.Password == "unsupported" {
				<-block
				return nil, ErrCredentialsNotSupported
			}
			return fake.mountLayers(ctx, env)
		}))
		const ref = "example.com/app:v1"
		setCreds(t, d, rootA(d), "bad-format", &client.AuthConfig{Username: "u", Password: "unsupported"}, 1)
		setCreds(t, d, rootA(d), "good-format", &client.AuthConfig{Username: "u", Password: "good"}, 1)
		errA := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "bad-format"})
			errA <- err
		}()
		synctest.Wait()
		errB := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: "good-format"})
			errB <- err
		}()
		synctest.Wait()
		close(block)
		if err := <-errA; !errors.Is(err, client.ErrNotSupported) || !errors.Is(err, ErrCredentialsNotSupported) {
			t.Errorf("caller A error = %v, want ErrCredentialsNotSupported", err)
		}
		if err := <-errB; err != nil {
			t.Errorf("caller B error = %v, want nil", err)
		}
	})
}

// SetCredentials calls give the hook credentials one at a time per image, and
// each gives the newest it holds, so an older call that finishes last cannot
// replace newer credentials.
func TestDriverSetCredentialsKeepsNewestCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		var mu sync.Mutex
		var last string
		d, _ := newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(func(_ context.Context, _, _ string, auth *client.AuthConfig) error {
				if auth.Password == "old" {
					<-block
				}
				mu.Lock()
				defer mu.Unlock()
				last = auth.Password
				return nil
			}))
		prepare(t, d, "example.com/app:v1", "a")
		refresh := func(password string, generation int64) <-chan error {
			errc := make(chan error, 1)
			go func() {
				_, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: &client.AuthConfig{Username: "u", Password: password}, Generation: generation})
				errc <- err
			}()
			return errc
		}
		oldDone := refresh("old", 2)
		synctest.Wait()
		newDone := refresh("new", 3)
		synctest.Wait()
		close(block)
		for _, errc := range []<-chan error{oldDone, newDone} {
			if err := <-errc; err != nil {
				t.Errorf("SetCredentials = %v, want nil", err)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if last != "new" {
			t.Errorf("hook got %q last, want the newest credentials", last)
		}
	})
}

// Distinct repositories resolving to the same digest get separate mounts so
// lazy-streaming providers keep repository-specific credentials isolated.
func TestDriverSeparatesDifferentReposSameDigest(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const repoA = "example.com/team-a/app:v1"
	repoB := "mirror.example.com/team-b/app@" + digestOf(repoA)
	resA := prepare(t, d, repoA, "a")
	resB := prepare(t, d, repoB, "b")
	if resA.Rootfs.Dir == resB.Rootfs.Dir {
		t.Errorf("different repositories shared rootfs %q, want separate mounts", resA.Rootfs.Dir)
	}
	if views := snap.views(); views != 4 {
		t.Errorf("View calls = %d, want 4 (2 per repository)", views)
	}
	release(t, d, "a")
	release(t, d, "b")
}

// Close racing with ReleaseImage's unbind does not tear down the image.
func TestDriverCloseDuringReleaseLeavesImageMounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, snap := newTestDriver(t, WithIdleTTL(0))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "a")
		entered := make(chan struct{})
		proceed := make(chan struct{})
		mounts(d).unmountHook = func(string) {
			close(entered)
			<-proceed
		}
		relErr := make(chan error, 1)
		go func() {
			relErr <- d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "a"})
		}()
		<-entered
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		close(proceed)
		if err := <-relErr; !errors.Is(err, ErrClosed) {
			t.Errorf("ReleaseImage during Close = %v, want ErrClosed", err)
		}
		if got := snap.removed(); len(got) != 0 {
			t.Errorf("removed %v after Close, want none", got)
		}
		if !exists(workDirOf(d, ref)) {
			t.Error("work dir removed during Close, want it kept for restart")
		}
	})
}

// Transient stat errors fail PrepareImage without unmounting a healthy image,
// while ENOTCONN treats a dead FUSE endpoint as missing and reprepares it.
func TestDriverPrepareStatErrors(t *testing.T) {
	var mu sync.Mutex
	var statErr error
	setStatErr := func(err error) {
		mu.Lock()
		statErr = err
		mu.Unlock()
	}
	statFn := func(name string) (os.FileInfo, error) {
		mu.Lock()
		err := statErr
		mu.Unlock()
		if err != nil {
			return nil, err
		}
		return os.Stat(name)
	}
	d, snap := newTestDriver(t, withStat(statFn))
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")

	setStatErr(syscall.EIO)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("PrepareImage with EIO = %v, want EIO", err)
	}
	if viewsAfterEIO := snap.views(); viewsAfterEIO != 2 {
		t.Errorf("View calls after transient EIO = %d, want 2 (no destructive reprepare)", viewsAfterEIO)
	}

	var snap2 *fakeProvider
	var d2 *Driver
	d2, snap2 = newTestDriver(t,
		withStat(statFn),
		WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			setStatErr(nil)
			return snap2.mountLayers(ctx, env)
		}))
	setStatErr(nil)
	prepare(t, d2, ref, "a")
	setStatErr(syscall.ENOTCONN)
	if _, err := d2.PrepareImage(t.Context(), rootA(d2), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); err != nil {
		t.Fatalf("PrepareImage after ENOTCONN: %v", err)
	}
	if viewsAfterENOTCONN := snap2.views(); viewsAfterENOTCONN != 4 {
		t.Errorf("View calls after ENOTCONN = %d, want 4 (reprepared)", viewsAfterENOTCONN)
	}
}

// Unused credentials are swept from memory after the grace period even when no
// further RPCs arrive.
func TestDriverSweepsIdleCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithCredentialGracePeriod(5*time.Minute))
		setCreds(t, d, rootA(d), "idle-key", &client.AuthConfig{Username: "u", Password: "secret"}, 1)
		time.Sleep(6 * time.Minute)
		synctest.Wait()
		d.mu.Lock()
		_, stillPresent := d.creds[authScope{mountRoot: rootA(d), authKey: "idle-key"}]
		d.mu.Unlock()
		if stillPresent {
			t.Error("idle credentials remained in memory after grace period")
		}
	})
}

// SetCredentials waits for the preparations of its own images only, so a
// slow mount does not hold up calls for other auth keys.
func TestDriverSetCredentialsWaitsForOwnImagesOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const app, slow = "example.com/app:v1", "example.com/slow:v1"
		block := make(chan struct{})
		rec := &refreshRecorder{}
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(rec.hook),
			WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
				if env.ImageRef == slow {
					<-block
				}
				return fake.mountLayers(ctx, env)
			}))
		prepare(t, d, app, "a")
		setCreds(t, d, rootA(d), "slow", testAuth, 1)
		prepared := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: slow, HolderID: "s", AuthKey: "slow"})
			prepared <- err
		}()
		synctest.Wait()
		slowSet := make(chan error, 1)
		go func() {
			_, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: "slow", AuthConfig: testAuth, Generation: 2})
			slowSet <- err
		}()
		synctest.Wait()
		appSet := make(chan error, 1)
		go func() {
			_, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: testAuth, Generation: 2})
			appSet <- err
		}()
		synctest.Wait()
		select {
		case err := <-appSet:
			if err != nil {
				t.Errorf("SetCredentials for another auth key = %v, want nil", err)
			}
		default:
			t.Error("SetCredentials for another auth key waits for a preparation of an image it does not hold")
			defer func() { <-appSet }()
		}
		close(block)
		for _, errc := range []<-chan error{prepared, slowSet} {
			if err := <-errc; err != nil {
				t.Errorf("got %v, want nil", err)
			}
		}
		if _, ok := rec.take()[CanonicalImageRef(slow, digestOf(slow))]; !ok {
			t.Errorf("SetCredentials did not give the hook the credentials of %s after its preparation", slow)
		}
	})
}

// NewDriver rejects invalid provider names, missing layer mounter, and "/"
// mount root, and PrepareImage returns an isolated deep copy of Config.
func TestDriverValidationAndConfigDeepCopy(t *testing.T) {
	for _, name := range []string{"", ".", "..", "a/b", `a\b`} {
		if _, err := NewDriver(name, WithMountRoots("/var/lib/ate"), WithLayerMounter(nopLayerMounter), WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)); err == nil {
			t.Errorf("NewDriver(%q) succeeded, want error", name)
		}
	}
	if _, err := NewDriver("ok", WithMountRoots("/"), WithLayerMounter(nopLayerMounter), WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)); err == nil {
		t.Error("NewDriver with mount root / succeeded, want error")
	}
	if _, err := NewDriver("ok", WithMountRoots("/var/lib/ate")); err == nil {
		t.Error("NewDriver without WithLayerMounter succeeded, want error")
	}

	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }))
	res1 := prepare(t, d, "example.com/app:v1", "a")
	if res1.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Errorf("PrepareImage AuthRefresh for authenticated holder = %v, want REQUIRED", res1.AuthRefresh)
	}
	resAnon, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "anon"})
	if err != nil {
		t.Fatalf("PrepareImage anonymous: %v", err)
	}
	if resAnon.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		t.Errorf("PrepareImage AuthRefresh for anonymous holder = %v, want NOT_NEEDED", resAnon.AuthRefresh)
	}
	res1.Config.Entrypoint[0] = "/mutated"
	res2 := prepare(t, d, "example.com/app:v1", "b")
	if res2.Config.Entrypoint[0] != "/bin/agent" {
		t.Errorf("mutating first result corrupted cached config: got %q", res2.Config.Entrypoint[0])
	}
}

func TestDriverExistingHolderPinnedOnTagMove(t *testing.T) {
	var cur atomic.Pointer[string]
	d1, d2 := digestOf("v1"), digestOf("v2")
	cur.Store(&d1)
	d, _ := newTestDriver(t, WithIdleTTL(0), WithImageResolver(func(_ context.Context, _ string, _ authn.Keychain, _ *client.AuthConfig) (*ResolvedImage, error) {
		return &ResolvedImage{Digest: *cur.Load(), Config: &v1.Config{}, DiffIDs: testDiffIDs, LayerDigests: testDiffIDs}, nil
	}))
	setCreds(t, d, rootA(d), "other-key", testAuth, 1)

	first, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:latest", HolderID: "h1", AuthKey: testAuthKey})
	if err != nil {
		t.Fatalf("first PrepareImage: %v", err)
	}
	cur.Store(&d2)
	// Another auth key moves resolvedMeta to d2; rotating h1's creds also clears d.checked.
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:latest", HolderID: "h2", AuthKey: "other-key"}); err != nil {
		t.Fatalf("second holder PrepareImage: %v", err)
	}
	setCreds(t, d, rootA(d), testAuthKey, &client.AuthConfig{Username: "u", Password: "p2"}, 2)

	retry, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:latest", HolderID: "h1", AuthKey: testAuthKey})
	if err != nil {
		t.Fatalf("retry PrepareImage: %v", err)
	}
	if retry.ImageDigest != first.ImageDigest {
		t.Errorf("retry digest = %s, want pinned %s", retry.ImageDigest, first.ImageDigest)
	}
	if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "h1"}); err != nil {
		t.Fatalf("ReleaseImage h1: %v", err)
	}
	d.mu.Lock()
	_, orphan := d.images[CanonicalImageRef("example.com/app:latest", d1)]
	d.mu.Unlock()
	if orphan {
		t.Error("d1 stayed mounted after releasing its only holder")
	}
}

func TestDriverWaiterRetriesAfterCredentialRotation(t *testing.T) {
	started := make(chan struct{})
	h2Resolved := make(chan struct{})
	release := make(chan struct{})
	var calls, resolves atomic.Int32
	var fake *fakeProvider
	var d *Driver
	d, fake = newTestDriver(t,
		WithImageResolver(func(ctx context.Context, ref string, k authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
			if resolves.Add(1) == 2 {
				defer close(h2Resolved)
			}
			return staticResolver(testDiffIDs)(ctx, ref, k, auth)
		}),
		WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
				return nil, fmt.Errorf("stale token: %w", client.ErrCredentialsRejected)
			}
			return fake.mountLayers(ctx, env)
		}),
	)

	errCh := make(chan error, 1)
	go func() {
		_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "h1", AuthKey: testAuthKey})
		errCh <- err
	}()
	<-started

	setCreds(t, d, rootA(d), testAuthKey, &client.AuthConfig{Username: "u", Password: "new"}, 2)
	waitCh := make(chan error, 1)
	go func() {
		_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "h2", AuthKey: testAuthKey})
		waitCh <- err
	}()
	<-h2Resolved
	close(release)

	if err := <-errCh; !errors.Is(err, client.ErrCredentialsRejected) {
		t.Fatalf("h1 error = %v, want ErrCredentialsRejected", err)
	}
	if err := <-waitCh; err != nil {
		t.Fatalf("h2 error = %v, want nil after generation rotation", err)
	}
}

func TestDriverReleaseMissingImageAndConflictResolutionCache(t *testing.T) {
	bResolving := make(chan struct{})
	aDone := make(chan struct{})
	d, _ := newTestDriver(t,
		WithCredentialGracePeriod(time.Hour),
		WithImageResolver(func(ctx context.Context, ref string, k authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
			if ref == "example.com/b:v1" {
				close(bResolving)
				<-aDone
			}
			return staticResolver(testDiffIDs)(ctx, ref, k, auth)
		}),
	)
	conflictCh := make(chan error, 1)
	go func() {
		_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/b:v1", HolderID: "h1", AuthKey: testAuthKey})
		conflictCh <- err
	}()
	<-bResolving
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/a:v1", HolderID: "h1", AuthKey: testAuthKey}); err != nil {
		t.Fatalf("PrepareImage a: %v", err)
	}
	close(aDone)
	if err := <-conflictCh; !errors.Is(err, ErrHolderConflict) {
		t.Fatalf("PrepareImage conflict error = %v, want ErrHolderConflict", err)
	}
	keyB := CanonicalImageRef("example.com/b:v1", digestOf("example.com/b:v1"))
	d.mu.Lock()
	if _, leaked := d.resolvedMeta["example.com/b:v1"]; leaked {
		t.Error("ErrHolderConflict populated resolvedMeta")
	}
	if _, leaked := d.checked[accessKey{mountRoot: rootA(d), authKey: testAuthKey, imageKey: keyB}]; leaked {
		t.Error("ErrHolderConflict populated checked")
	}
	keyA := CanonicalImageRef("example.com/a:v1", digestOf("example.com/a:v1"))
	delete(d.images, keyA)
	d.credsTimer.Stop()
	d.credsTimer = nil
	d.mu.Unlock()

	if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "h1"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	d.mu.Lock()
	_, hasMeta := d.resolvedMeta["example.com/a:v1"]
	hasTimer := d.credsTimer != nil
	d.mu.Unlock()
	if hasMeta {
		t.Errorf("resolved cache retained after releasing imageless holder: meta=%v", hasMeta)
	}
	if !hasTimer {
		t.Error("credsTimer not armed after releasing last imageless holder")
	}
}

// Multiple WithCloseHook options run in order, join errors, and run only once.
func TestDriverCloseHooks(t *testing.T) {
	var order []string
	errA := errors.New("close a")
	errB := errors.New("close b")
	dir := t.TempDir()
	d, err := NewDriver("test-provider",
		WithWorkDir(filepath.Join(dir, "work")),
		WithMountRoots(filepath.Join(dir, "root-a")),
		WithLayerMounter(nopLayerMounter),
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
		WithCloseHook(func() error { order = append(order, "a"); return errA }),
		WithCloseHook(nil),
		WithCloseHook(func() error { order = append(order, "b"); return errB }),
	)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	err = d.Close()
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Errorf("Close error = %v, want joined %v and %v", err, errA, errB)
	}
	if !slices.Equal(order, []string{"a", "b"}) {
		t.Errorf("close order = %v, want [a b]", order)
	}
	if err := d.Close(); err != nil {
		t.Errorf("second Close error = %v, want nil", err)
	}
	if len(order) != 2 {
		t.Errorf("close hooks ran %d times across two Close calls, want 2", len(order))
	}
}

func TestDriverBindRootfsUnmountsStaleDir(t *testing.T) {
	d, _ := newTestDriver(t)
	workDir := filepath.Join(d.workDir, "img")
	rootfs := filepath.Join(workDir, rootfsDir)
	if err := os.MkdirAll(rootfs, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeImageMetadata(workDir, &persistedImage{ImageRef: "example.com/img:v1", Digest: "sha256:test"}); err != nil {
		t.Fatal(err)
	}
	dir := d.bindDir(rootA(d), workDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := mounts(d).BindReadOnly(rootfs, dir); err != nil {
		t.Fatal(err)
	}
	if err := d.bindRootfs("example.com/img@sha256:test", workDir, rootfs, rootA(d), nil); err != nil {
		t.Fatalf("bindRootfs over stale mount: %v", err)
	}
}

func TestDriverSetCredentialsAfterClose(t *testing.T) {
	d, _ := newTestDriver(t)
	prepare(t, d, "example.com/app:v1", "a")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: testAuth, Generation: 2}); !errors.Is(err, ErrClosed) {
		t.Errorf("SetCredentials after Close = %v, want ErrClosed", err)
	}
}

// Distinct repositories resolving to the same digest refresh independently,
// and releasing the winning scope on a shared same-repo image fails over
// credentials to the remaining scope.
func TestDriverSetCredentialsSeparatesReposAndFailsOver(t *testing.T) {
	rec := &refreshRecorder{}
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(rec.hook))
	const repoA = "example.com/app:v1"
	repoASame := "example.com/app@" + digestOf(repoA)
	mirror := "mirror.example.com/app@" + digestOf(repoA)

	setCreds(t, d, rootA(d), "scope-a", &client.AuthConfig{Username: "a", Password: "pa"}, 2)
	setCreds(t, d, rootA(d), "scope-b", &client.AuthConfig{Username: "b", Password: "pb"}, 5)
	setCreds(t, d, rootA(d), "mirror", &client.AuthConfig{Username: "m", Password: "pm"}, 10)

	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: repoA, HolderID: "h-a", AuthKey: "scope-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: repoASame, HolderID: "h-b", AuthKey: "scope-b"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: mirror, HolderID: "h-m", AuthKey: "mirror"}); err != nil {
		t.Fatal(err)
	}
	rec.take()

	// Mirror has generation 10, but repoA is a distinct repository so scope-b (gen 6) still refreshes repoA.
	setCreds(t, d, rootA(d), "scope-b", &client.AuthConfig{Username: "b", Password: "pb2"}, 6)
	calls := rec.take()
	if c, ok := calls[CanonicalImageRef(repoA, digestOf(repoA))]; len(calls) != 1 || !ok || c.auth.Password != "pb2" {
		t.Errorf("repoA refresh calls = %+v, want only repoA with pb2", calls)
	}

	// Releasing h-b (winning scope-b) fails over repoA credentials to remaining scope-a.
	if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "h-b"}); err != nil {
		t.Fatal(err)
	}
	calls = rec.take()
	if c, ok := calls[CanonicalImageRef(repoA, digestOf(repoA))]; len(calls) != 1 || !ok || c.auth.Password != "pa" {
		t.Errorf("failover calls after ReleaseImage = %+v, want repoA with pa", calls)
	}

	// Re-add h-b (gen 6 beats gen 2) and drop it via ReconcileImages to verify reconcile failover.
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: repoASame, HolderID: "h-b2", AuthKey: "scope-b", Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	rec.take()
	if _, err := d.ReconcileImages(t.Context(), rootA(d), []string{"h-a", "h-m"}, 1); err != nil {
		t.Fatal(err)
	}
	calls = rec.take()
	if c, ok := calls[CanonicalImageRef(repoA, digestOf(repoA))]; len(calls) != 1 || !ok || c.auth.Password != "pa" {
		t.Errorf("failover calls after ReconcileImages = %+v, want repoA with pa", calls)
	}
}

// Canceled pushCreds, in-flight retries after failure, and mounter
// ErrCredentialsRejected keep the auth key marked failed until a push succeeds.
func TestDriverFailedCredentialsTracking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rejectMount atomic.Bool
		blockHook := make(chan struct{})
		enteredHook := make(chan struct{}, 4)
		var hookBlocked atomic.Bool
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
				if rejectMount.Load() {
					return nil, client.ErrCredentialsRejected
				}
				return fake.mountLayers(ctx, env)
			}),
			WithAuthRefreshHook(func(_ context.Context, _, _ string, _ *client.AuthConfig) error {
				if hookBlocked.Load() {
					enteredHook <- struct{}{}
					<-blockHook
				}
				return nil
			}))

		// 1. Mounter returning ErrCredentialsRejected marks scope failed.
		const ref1 = "example.com/reject:v1"
		prepare(t, d, "example.com/held:v1", "held")
		rejectMount.Store(true)
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref1, HolderID: "r", AuthKey: testAuthKey}); !errors.Is(err, client.ErrCredentialsRejected) {
			t.Fatalf("PrepareImage with mounter rejection = %v, want ErrCredentialsRejected", err)
		}
		rejectMount.Store(false)
		if got, want := authKeysNeeding(d), []string{rootA(d) + " " + testAuthKey}; !slices.Equal(got, want) {
			t.Fatalf("auth keys needing creds after mounter rejection = %q, want %q", got, want)
		}

		// Attach "other" before blocking the hook so warm PrepareImage finishes
		// syncing "other" while the hook is unblocked.
		setCreds(t, d, rootA(d), "other", testAuth, 1)
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/held:v1", HolderID: "o", AuthKey: "other"}); err != nil {
			t.Fatal(err)
		}

		// 2. Replacing failed credentials keeps them marked failed until hook succeeds.
		hookBlocked.Store(true)
		retryDone := make(chan error, 1)
		go func() {
			_, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{
				AuthKey:    testAuthKey,
				AuthConfig: &client.AuthConfig{Username: "u", Password: "p2"},
				Generation: 2,
			})
			retryDone <- err
		}()
		<-enteredHook
		if got, want := authKeysNeeding(d), []string{rootA(d) + " " + testAuthKey}; !slices.Equal(got, want) {
			t.Errorf("auth keys needing creds while retry hook blocked = %q, want %q", got, want)
		}
		// 3. A canceled SetCredentials waiting on the push lock marks its own scope failed.
		cancelCtx, cancel := context.WithCancel(t.Context())
		canceledDone := make(chan error, 1)
		go func() {
			_, err := d.SetCredentials(cancelCtx, rootA(d), &client.SetCredentialsRequest{
				AuthKey:    "other",
				AuthConfig: &client.AuthConfig{Username: "u", Password: "p3"},
				Generation: 2,
			})
			canceledDone <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-canceledDone; !errors.Is(err, ErrUnavailable) {
			t.Errorf("canceled SetCredentials = %v, want ErrUnavailable", err)
		}
		if got := authKeysNeeding(d); !slices.Contains(got, rootA(d)+" other") {
			t.Errorf("auth keys needing creds after canceled push = %q, want other included", got)
		}

		hookBlocked.Store(false)
		close(blockHook)
		if err := <-retryDone; err != nil {
			t.Fatalf("retry SetCredentials: %v", err)
		}
		if got, want := authKeysNeeding(d), []string{rootA(d) + " other"}; !slices.Equal(got, want) {
			t.Errorf("auth keys needing creds after retry succeeded = %q, want %q", got, want)
		}
	})
}

// Per-image push locks allow SetCredentials calls for unrelated images to run
// concurrently without head-of-line blocking.
func TestDriverSetCredentialsConcurrentUnrelatedImages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const imgA, imgB = "example.com/a:v1", "example.com/b:v1"
		blockA := make(chan struct{})
		enteredA := make(chan struct{})
		var pushedB atomic.Bool
		d, _ := newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(func(_ context.Context, _, imageRef string, _ *client.AuthConfig) error {
				if imageRef == imgA {
					close(enteredA)
					<-blockA
				}
				if imageRef == imgB {
					pushedB.Store(true)
				}
				return nil
			}))
		setCreds(t, d, rootA(d), "key-a", testAuth, 1)
		setCreds(t, d, rootA(d), "key-b", testAuth, 1)
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: imgA, HolderID: "a", AuthKey: "key-a"}); err != nil {
			t.Fatal(err)
		}
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: imgB, HolderID: "b", AuthKey: "key-b"}); err != nil {
			t.Fatal(err)
		}
		doneA := make(chan error, 1)
		go func() {
			_, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: "key-a", AuthConfig: testAuth, Generation: 2})
			doneA <- err
		}()
		<-enteredA
		if _, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{AuthKey: "key-b", AuthConfig: testAuth, Generation: 2}); err != nil {
			t.Fatalf("SetCredentials for unrelated image B blocked or failed: %v", err)
		}
		if !pushedB.Load() {
			t.Error("hook was not called for unrelated image B")
		}
		close(blockA)
		if err := <-doneA; err != nil {
			t.Fatalf("SetCredentials for image A: %v", err)
		}
	})
}

func TestDefaultImageResolverMultiArch(t *testing.T) {
	srv := httptest.NewServer(registry.New())
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	makeLayer := func(name, content string) v1.Layer {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		raw := buf.Bytes()
		layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(raw)), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return layer
	}

	hostImg, err := mutate.AppendLayers(empty.Image, makeLayer("host1.txt", "host-layer-1"), makeLayer("host2.txt", "host-layer-2"))
	if err != nil {
		t.Fatal(err)
	}
	hostImg, err = mutate.Config(hostImg, v1.Config{Entrypoint: []string{"/bin/host"}})
	if err != nil {
		t.Fatal(err)
	}
	otherImg, err := mutate.AppendLayers(empty.Image, makeLayer("other.txt", "other-layer"))
	if err != nil {
		t.Fatal(err)
	}
	otherImg, err = mutate.Config(otherImg, v1.Config{Entrypoint: []string{"/bin/other"}})
	if err != nil {
		t.Fatal(err)
	}

	otherArch := "s390x"
	if runtime.GOARCH == otherArch {
		otherArch = "riscv64"
	}
	idx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: otherImg,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: otherArch},
			},
		},
		mutate.IndexAddendum{
			Add: hostImg,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH},
			},
		},
	)
	tagRef, err := name.ParseReference(u.Host + "/test/multi:v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(tagRef, idx); err != nil {
		t.Fatalf("WriteIndex: %v", err)
	}

	idxDigest, err := idx.Digest()
	if err != nil {
		t.Fatal(err)
	}
	hostDigest, err := hostImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	hostCfg, err := hostImg.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	hostManifest, err := hostImg.Manifest()
	if err != nil {
		t.Fatal(err)
	}

	for _, ref := range []string{tagRef.String(), u.Host + "/test/multi@" + idxDigest.String()} {
		resolved, err := defaultImageResolver(t.Context(), ref, nil, nil)
		if err != nil {
			t.Fatalf("defaultImageResolver(%s): %v", ref, err)
		}
		if resolved.Digest != idxDigest.String() {
			t.Errorf("%s: Digest = %s, want index digest %s", ref, resolved.Digest, idxDigest)
		}
		if resolved.ManifestDigest != hostDigest.String() {
			t.Errorf("%s: ManifestDigest = %s, want host manifest digest %s", ref, resolved.ManifestDigest, hostDigest)
		}
		if resolved.Digest == resolved.ManifestDigest {
			t.Errorf("%s: index digest and host manifest digest unexpectedly equal (%s)", ref, resolved.Digest)
		}
		if !slices.Equal(resolved.Config.Entrypoint, []string{"/bin/host"}) {
			t.Errorf("%s: Entrypoint = %v, want [/bin/host]", ref, resolved.Config.Entrypoint)
		}
		if len(resolved.DiffIDs) != len(hostCfg.RootFS.DiffIDs) || len(resolved.LayerDigests) != len(hostManifest.Layers) {
			t.Errorf("%s: got %d diffIDs / %d layers, want %d / %d",
				ref, len(resolved.DiffIDs), len(resolved.LayerDigests), len(hostCfg.RootFS.DiffIDs), len(hostManifest.Layers))
		}
	}
}

func TestDriverMaxSequenceIncludesCredsAndHolders(t *testing.T) {
	d, _ := newTestDriver(t)
	if _, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{
		AuthKey:    testAuthKey,
		AuthConfig: testAuth,
		Generation: 500,
	}); err != nil {
		t.Fatalf("SetCredentials rootA: %v", err)
	}
	if _, err := d.SetCredentials(t.Context(), rootB(d), &client.SetCredentialsRequest{
		AuthKey:    testAuthKey,
		AuthConfig: testAuth,
		Generation: 900,
	}); err != nil {
		t.Fatalf("SetCredentials rootB: %v", err)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{
		ImageRef: "example.com/app:v1",
		HolderID: "h1",
		AuthKey:  testAuthKey,
		Sequence: 100,
	}); err != nil {
		t.Fatalf("PrepareImage h1: %v", err)
	}
	if got := d.MaxSequence(rootA(d)); got != 500 {
		t.Errorf("MaxSequence(rootA) = %d, want 500 from creds generation", got)
	}
	if got := d.MaxSequence(rootB(d)); got != 900 {
		t.Errorf("MaxSequence(rootB) = %d, want 900", got)
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{
		ImageRef: "example.com/app:v1",
		HolderID: "h2",
		AuthKey:  testAuthKey,
		Sequence: 700,
	}); err != nil {
		t.Fatalf("PrepareImage h2: %v", err)
	}
	if got := d.MaxSequence(rootA(d)); got != 700 {
		t.Errorf("MaxSequence(rootA) after seq 700 = %d, want 700", got)
	}
}

func TestDriverReleaseImageRejectsUnservedMountRoot(t *testing.T) {
	d, _ := newTestDriver(t)
	err := d.ReleaseImage(t.Context(), "/not/served", &client.ReleaseRequest{HolderID: "h1"})
	if !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("ReleaseImage on unserved root = %v, want ErrNotSupported", err)
	}
}

// Upgrading plan.authGen to a newer SetCredentials generation before mounting
// must not mark that unverified generation as checked in d.checked.
func TestDriverColdPrepareDoesNotCacheUnverifiedCredsGen(t *testing.T) {
	const ref = "example.com/private:v1"
	var d *Driver
	var resolveCalls atomic.Int32
	d, _ = newTestDriver(t, WithImageResolver(func(ctx context.Context, r string, k authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
		n := resolveCalls.Add(1)
		if n == 1 {
			// Simulate SetCredentials(gen=2) arriving after gen=1 verified against the registry
			// and before acquireImageSlotLocked upgrades plan.auth for the cold mount.
			if _, err := d.SetCredentials(ctx, rootA(d), &client.SetCredentialsRequest{
				AuthKey:    testAuthKey,
				AuthConfig: &client.AuthConfig{Username: "u", Password: "revoked"},
				Generation: 2,
			}); err != nil {
				return nil, err
			}
			return staticResolver(testDiffIDs)(ctx, r, k, auth)
		}
		if auth != nil && auth.Password == "revoked" {
			return nil, &transport.Error{StatusCode: http.StatusUnauthorized}
		}
		return staticResolver(testDiffIDs)(ctx, r, k, auth)
	}))

	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{
		ImageRef: ref,
		HolderID: "a",
		AuthKey:  testAuthKey,
	}); err != nil {
		t.Fatalf("first PrepareImage: %v", err)
	}
	// Second PrepareImage runs under gen=2 ("revoked") and must re-verify against
	// the registry rather than trusting the unverified upgraded mount generation.
	_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{
		ImageRef: ref,
		HolderID: "b",
		AuthKey:  testAuthKey,
	})
	if !errors.Is(err, client.ErrCredentialsRejected) {
		t.Fatalf("second PrepareImage under unverified gen=2 = %v, want ErrCredentialsRejected", err)
	}
	if got := resolveCalls.Load(); got != 2 {
		t.Errorf("resolve calls = %d, want 2", got)
	}
}

// When the cold-prepare leader upgrades to a newer credential generation and fails,
// waiters that entered under the older generation must fail fast instead of serially
// retrying the same failing generation.
func TestDriverWaiterFailsFastWhenLeaderUpgradesCredsGen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/fail:v1"
		var mountCalls atomic.Int32
		bothInResolver := make(chan struct{})
		releaseResolvers := make(chan struct{})
		var resolvedCount atomic.Int32
		leaderMounted := make(chan struct{})
		releaseLeader := make(chan struct{})
		var d *Driver
		d, _ = newTestDriver(t,
			WithImageResolver(func(ctx context.Context, r string, k authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
				if resolvedCount.Add(1) == 2 {
					close(bothInResolver)
				}
				<-releaseResolvers
				return staticResolver(testDiffIDs)(ctx, r, k, auth)
			}),
			WithLayerMounter(func(_ context.Context, _ *MountEnv) (*MountedLayers, error) {
				if mountCalls.Add(1) == 1 {
					close(leaderMounted)
					<-releaseLeader
				}
				return nil, errors.New("backend failure")
			}),
		)

		// Gate leader and waiter so both capture gen=1 in resolvePlan, then bump
		// creds to gen=2 before either enters acquireImageSlotLocked.
		resCh1 := make(chan error, 1)
		resCh2 := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey})
			resCh1 <- err
		}()
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey})
			resCh2 <- err
		}()
		<-bothInResolver
		if _, err := d.SetCredentials(t.Context(), rootA(d), &client.SetCredentialsRequest{
			AuthKey:    testAuthKey,
			AuthConfig: &client.AuthConfig{Username: "u", Password: "p2"},
			Generation: 2,
		}); err != nil {
			t.Fatalf("SetCredentials gen=2: %v", err)
		}
		close(releaseResolvers)
		<-leaderMounted
		// Wait for the other goroutine to reach <-active.done.
		synctest.Wait()
		close(releaseLeader)

		if err := <-resCh1; err == nil {
			t.Fatal("leader PrepareImage succeeded, want error")
		}
		if err := <-resCh2; err == nil {
			t.Fatal("waiter PrepareImage succeeded, want error")
		}
		if got := mountCalls.Load(); got != 1 {
			t.Errorf("layerMounter calls = %d, want 1 (waiter should fail fast on matching curGen)", got)
		}
	})
}

// A partial unmountImage failure during cold reprepare must remove already-unmounted
// roots from prev.bindRoots so a subsequent PrepareImage does not return an unmounted dir.
func TestDriverPartialUnmountOnReprepareCleansBindRoots(t *testing.T) {
	const ref = "example.com/reprep:v1"
	var missing atomic.Bool
	d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
		if missing.Load() {
			return nil, os.ErrNotExist
		}
		return os.Stat(name)
	}))
	prepareIn(t, d, rootA(d), ref, "a")
	prepareIn(t, d, rootB(d), ref, "b")

	workDir := workDirOf(d, ref)
	bindA := d.bindDir(rootA(d), workDir)
	bindB := d.bindDir(rootB(d), workDir)

	// Force reprepare where rootA unmounts cleanly but rootB fails to unmount.
	missing.Store(true)
	mounts(d).unmountErr = errors.New("device busy")
	mounts(d).unmountErrAt = bindB
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a2", AuthKey: testAuthKey}); err == nil {
		t.Fatal("reprepare with rootB unmount error succeeded, want error")
	}

	// Restore layer visibility and clear unmount error. rootA was unmounted during
	// the failed reprepare, so PrepareImage on rootA must re-bind it instead of
	// returning an unmounted directory.
	missing.Store(false)
	mounts(d).unmountErr = nil
	mounts(d).unmountErrAt = ""
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a3", AuthKey: testAuthKey}); err != nil {
		t.Fatalf("PrepareImage after partial unmount: %v", err)
	}
	if mounts(d).source(bindA) == "" {
		t.Errorf("bindA %s is not mounted after PrepareImage following partial unmount", bindA)
	}
}

// A stale idle timer callback blocked on an in-flight op across reuse and re-release
// must not evict the image before its new idle TTL expires.
func TestDriverStaleIdleTimerDoesNotEvictReusedImage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/idle:v1"
		d, _ := newTestDriver(t, WithIdleTTL(time.Minute))
		prepare(t, d, ref, "a")
		release(t, d, "a")

		imageKey := CanonicalImageRef(ref, digestOf(ref))
		// Hold an op so timer gen=1 fires at t=1m and blocks on <-op.done.
		d.mu.Lock()
		img := d.images[imageKey]
		op := d.beginOpLocked(imageKey)
		d.mu.Unlock()

		time.Sleep(time.Minute)
		synctest.Wait()

		// While timer gen=1 is blocked on <-op.done, re-arm the idle timer (as
		// happens when another holder reuses and releases the same mountedImage),
		// then end the op. The woken timer gen=1 must see its generation is stale.
		d.mu.Lock()
		if !d.startIdleTimerLocked(img) {
			d.mu.Unlock()
			t.Fatal("startIdleTimerLocked = false, want true")
		}
		d.endOpLocked(imageKey, op)
		d.mu.Unlock()

		time.Sleep(30 * time.Second)
		synctest.Wait()
		d.mu.Lock()
		cur := d.images[imageKey]
		d.mu.Unlock()
		if cur != img {
			t.Fatal("stale idle timer evicted reused image before its new idle TTL")
		}

		time.Sleep(30 * time.Second)
		synctest.Wait()
		if exists(workDirOf(d, ref)) {
			t.Error("new idle timer did not evict image after full idle TTL")
		}
	})
}

// Close while waiting on a per-image push lock must return ErrClosed from both
// pushCreds and syncWarmImageCredsLocked.
func TestDriverCloseWhileWaitingOnPushLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/closepush:v1"
		d, _ := newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }))
		prepare(t, d, ref, "h1")
		imageKey := CanonicalImageRef(ref, digestOf(ref))
		scope := authScope{mountRoot: rootA(d), authKey: testAuthKey}

		if err := d.acquirePushLocks(t.Context(), []string{imageKey}); err != nil {
			t.Fatal(err)
		}
		c2 := &storedCreds{auth: &client.AuthConfig{Username: "u", Password: "p2"}, generation: 2}
		d.mu.Lock()
		d.creds[scope] = c2
		d.mu.Unlock()

		pushErrCh := make(chan error, 1)
		go func() {
			pushErrCh <- d.pushCreds(t.Context(), scope, c2)
		}()
		synctest.Wait()

		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		d.releasePushLocks([]string{imageKey})
		if err := <-pushErrCh; !errors.Is(err, ErrClosed) {
			t.Errorf("pushCreds after Close while waiting = %v, want ErrClosed", err)
		}
	})

	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/closewarm:v1"
		d, _ := newTestDriver(t,
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }))
		prepare(t, d, ref, "h1")
		imageKey := CanonicalImageRef(ref, digestOf(ref))
		scope := authScope{mountRoot: rootA(d), authKey: testAuthKey}

		if err := d.acquirePushLocks(t.Context(), []string{imageKey}); err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		img := d.images[imageKey]
		d.creds[scope] = &storedCreds{auth: &client.AuthConfig{Username: "u", Password: "p2"}, generation: 2}
		d.mu.Unlock()

		syncErrCh := make(chan error, 1)
		go func() {
			d.mu.Lock()
			err := d.syncWarmImageCredsLocked(t.Context(), img, ref)
			d.mu.Unlock()
			syncErrCh <- err
		}()
		synctest.Wait()

		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		d.releasePushLocks([]string{imageKey})
		if err := <-syncErrCh; !errors.Is(err, ErrClosed) {
			t.Errorf("syncWarmImageCredsLocked after Close while waiting = %v, want ErrClosed", err)
		}
	})
}
