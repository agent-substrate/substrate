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
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

func canProvide(t *testing.T, d *Driver, ref string) bool {
	t.Helper()
	ok, err := d.CanProvide(t.Context(), rootA(d), &client.CanProvideRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS})
	if err != nil {
		t.Fatalf("CanProvide(%s): %v", ref, err)
	}
	return ok
}

func TestDriverRemembersDeclines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, snap := newTestDriver(t, WithDeclineTTL(time.Minute))
		snap.declinePrep = true
		const ref = "example.com/plain:v1"
		prepares := snap.calls

		if !canProvide(t, d, ref) {
			t.Fatal("CanProvide = false before any decline")
		}
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
			t.Fatalf("PrepareImage = %v, want ErrNotSupported", err)
		}
		n := prepares()

		if canProvide(t, d, ref) {
			t.Error("CanProvide = true for a declined image")
		}
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
			t.Errorf("PrepareImage = %v, want ErrNotSupported", err)
		}
		if got := prepares(); got != n {
			t.Errorf("snapshotter got %d more Prepare calls for a declined image, want 0", got-n)
		}
		if !canProvide(t, d, "example.com/other:v1") {
			t.Error("CanProvide = false for an image that was not declined")
		}

		time.Sleep(2 * time.Minute)
		if !canProvide(t, d, ref) {
			t.Error("CanProvide = false after the decline TTL")
		}
	})
}

func TestDriverCanProvideChecksHealth(t *testing.T) {
	var healthy atomic.Bool
	d, _ := newTestDriver(t, WithProbeHook(func(context.Context) error {
		if !healthy.Load() {
			return errors.New("proxy down")
		}
		return nil
	}))
	const ref = "example.com/app:v1"

	if canProvide(t, d, ref) {
		t.Error("CanProvide = true while the provider is unhealthy")
	}
	healthy.Store(true)
	if !canProvide(t, d, ref) {
		t.Fatal("CanProvide = false while the provider is healthy")
	}
	if ok, err := d.CanProvide(t.Context(), "/not/served", &client.CanProvideRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS}); err != nil || ok {
		t.Errorf("CanProvide under a mount root the driver does not serve = %v, %v; want false", ok, err)
	}
	if ok, err := d.CanProvide(t.Context(), rootA(d), &client.CanProvideRequest{ImageRef: ref, Form: imageprovider.ImageForm(99)}); err != nil || ok {
		t.Errorf("CanProvide for an unsupported form = %v, %v; want false", ok, err)
	}
	prepare(t, d, ref, "a")
	healthy.Store(false)
	if !canProvide(t, d, ref) {
		t.Error("CanProvide = false for a mounted image")
	}
}

// Multiple WithProbeHook options compose in order, and a driver with no probe
// hooks succeeds immediately in CanProvide and waitReady.
func TestDriverProbeHooksAdditiveAndNoOpWhenEmpty(t *testing.T) {
	dEmpty, _ := newTestDriver(t, WithStartupTimeout(time.Minute))
	if err := dEmpty.waitReady(t.Context()); err != nil {
		t.Fatalf("waitReady with no probe hooks = %v, want nil", err)
	}
	if !canProvide(t, dEmpty, "example.com/app:v1") {
		t.Error("CanProvide with no probe hooks = false, want true")
	}

	var order []string
	var failSecond atomic.Bool
	failSecond.Store(true)
	d, _ := newTestDriver(t,
		WithProbeHook(func(context.Context) error { order = append(order, "first"); return nil }),
		WithProbeHook(nil),
		WithProbeHook(func(context.Context) error {
			order = append(order, "second")
			if failSecond.Load() {
				return errors.New("second failed")
			}
			return nil
		}),
	)
	if canProvide(t, d, "example.com/app:v1") {
		t.Error("CanProvide = true while second probe hook fails")
	}
	if !slices.Equal(order, []string{"first", "second"}) {
		t.Errorf("probe hook order = %v, want [first second]", order)
	}
	order = nil
	failSecond.Store(false)
	if !canProvide(t, d, "example.com/app:v1") {
		t.Error("CanProvide = false after both probe hooks pass")
	}
	if !slices.Equal(order, []string{"first", "second"}) {
		t.Errorf("probe hook order = %v, want [first second]", order)
	}
}

func TestDriverWaitReady(t *testing.T) {
	for _, tc := range []struct {
		name        string
		failures    int32
		wantErr     bool
		wantAttempt int32
	}{
		{name: "ready", failures: 0, wantAttempt: 1},
		{name: "ready after retries", failures: 3, wantAttempt: 4},
		{name: "never ready", failures: 1 << 30, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var attempts atomic.Int32
				d, _ := newTestDriver(t, WithStartupTimeout(time.Minute), WithProbeHook(func(context.Context) error {
					if attempts.Add(1) <= tc.failures {
						return errors.New("not ready")
					}
					return nil
				}))
				err := d.waitReady(t.Context())
				if (err != nil) != tc.wantErr {
					t.Fatalf("waitReady = %v, want error %v", err, tc.wantErr)
				}
				if !tc.wantErr && attempts.Load() != tc.wantAttempt {
					t.Errorf("health checks = %d, want %d", attempts.Load(), tc.wantAttempt)
				}
			})
		})
	}
}

// Once a decline expires, the driver drops the cached tag resolution so a tag
// updated to a streamable digest resolves to the new digest.
func TestDriverExpiredDeclineReResolvesMovedTag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cur atomic.Value
		cur.Store(digestOf("plain-v1"))
		d, snap := newTestDriver(t,
			WithDeclineTTL(time.Minute),
			WithImageResolver(func(_ context.Context, _ string, _ authn.Keychain, _ *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
				return cur.Load().(string), &v1.Config{Entrypoint: []string{"/bin/agent"}}, testDiffIDs, testDiffIDs, nil
			}))
		const ref = "example.com/app:latest"
		snap.declinePrep = true
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
			t.Fatalf("first PrepareImage = %v, want ErrNotSupported", err)
		}

		// Update tag to a streamable digest and wait past declineTTL. Calling
		// PrepareImage directly (without CanProvide first) must still re-resolve.
		cur.Store(digestOf("streamable-v2"))
		snap.declinePrep = false
		time.Sleep(2 * time.Minute)
		res, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey})
		if err != nil {
			t.Fatalf("PrepareImage after declineTTL: %v", err)
		}
		if res.ImageDigest != digestOf("streamable-v2") {
			t.Errorf("ImageDigest = %s, want %s", res.ImageDigest, digestOf("streamable-v2"))
		}
	})
}

// ErrCredentialsNotSupported does not mark the image declined for other auth keys.
func TestDriverCredentialsNotSupportedDoesNotPoisonDeclineCache(t *testing.T) {
	var fake *fakeProvider
	var d *Driver
	d, fake = newTestDriver(t,
		WithDeclineTTL(time.Minute),
		WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if env.AuthConfig != nil && env.AuthConfig.Password == "bad-format" {
				return nil, ErrCredentialsNotSupported
			}
			return fake.mountLayers(ctx, env)
		}))
	const ref = "example.com/app:v1"
	setCreds(t, d, rootA(d), "bad-key", &client.AuthConfig{Username: "u", Password: "bad-format"}, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "bad-key"}); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("PrepareImage with bad-key = %v, want ErrNotSupported", err)
	}
	if !canProvide(t, d, ref) {
		t.Error("CanProvide = false after ErrCredentialsNotSupported, want true")
	}
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); err != nil {
		t.Errorf("PrepareImage with valid key after ErrCredentialsNotSupported: %v", err)
	}
}
