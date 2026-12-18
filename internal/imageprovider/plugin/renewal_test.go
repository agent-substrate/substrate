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
	"net/http"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

func TestCredentialRenewalOptions(t *testing.T) {
	noHook := func(context.Context, string, string, *client.AuthConfig) error { return nil }
	for _, tc := range []struct {
		mode        string
		want        imageprovider.AuthRefresh
		wantRenewal time.Duration
		wantErr     bool
	}{
		{mode: CredentialRenewalClient, want: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED},
		{mode: CredentialRenewalSelf, want: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED, wantRenewal: DefaultSelfRenewalInterval},
		{mode: "", wantErr: true},
		{mode: "caller", wantErr: true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			opts, err := CredentialRenewalOptions(tc.mode)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("CredentialRenewalOptions(%q) error = %v, want error %v", tc.mode, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			d, _ := newTestDriver(t, append(opts, WithAuthRefreshHook(noHook))...)
			if d.authRefresh != tc.want || d.selfRenewal != tc.wantRenewal {
				t.Errorf("driver reports %v and renews every %v, want %v and %v", d.authRefresh, d.selfRenewal, tc.want, tc.wantRenewal)
			}
		})
	}
}

// resolveCall is what an ImageResolverFunc got.
type resolveCall struct {
	keychain bool
	auth     *client.AuthConfig
}

// A self-renewing driver reads the registry with its own keychain only, or
// anonymously for an empty auth key, exposes MountEnv.Keychain only on
// authenticated mounts, and renews credentials only for images with
// authenticated holders.
func TestDriverSelfRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu            sync.Mutex
			resolved      []resolveCall
			renewed       []string
			mountKeychain = make(map[string]bool)
		)
		resolver := func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
			mu.Lock()
			resolved = append(resolved, resolveCall{keychain: keychain != nil, auth: auth})
			mu.Unlock()
			return staticResolver(testDiffIDs)(ctx, ref, keychain, auth)
		}
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t,
			WithImageResolver(resolver),
			WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
				mu.Lock()
				mountKeychain[env.ImageRef] = env.Keychain != nil
				mu.Unlock()
				return fake.mountLayers(ctx, env)
			}),
			WithSelfRenewal(time.Minute),
			WithAuthRefreshHook(func(_ context.Context, _, imageRef string, auth *client.AuthConfig) error {
				if auth != nil {
					t.Errorf("hook got credentials %+v, want none", auth)
				}
				mu.Lock()
				renewed = append(renewed, imageRef)
				mu.Unlock()
				return nil
			}))
		const ref, anonRef = "example.com/app:v1", "example.com/public:v1"
		ctx := t.Context()
		// The driver needs no credentials for an auth key, and ignores
		// those the caller sets.
		if _, err := d.PrepareImage(ctx, rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "never-set"}); err != nil {
			t.Fatalf("PrepareImage: %v", err)
		}
		prepare(t, d, ref, "b")
		if _, err := d.PrepareImage(ctx, rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "c"}); err != nil {
			t.Fatalf("PrepareImage without an auth key: %v", err)
		}
		// An exclusively anonymous image must get nil MountEnv.Keychain and must
		// not be renewed by the self-renewal loop.
		if _, err := d.PrepareImage(ctx, rootA(d), &client.PrepareRequest{ImageRef: anonRef, HolderID: "anon"}); err != nil {
			t.Fatalf("PrepareImage anonymous image: %v", err)
		}
		res, err := d.SetCredentials(ctx, rootA(d), &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: &client.AuthConfig{Username: "caller", Password: "secret"}, Generation: 2})
		if err != nil || res.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
			t.Errorf("SetCredentials = %+v, %v; want AUTH_REFRESH_NOT_NEEDED", res, err)
		}

		time.Sleep(time.Minute)
		synctest.Wait()
		mu.Lock()
		// The first holder with each auth key resolves the image.
		if want := []resolveCall{{keychain: true}, {keychain: true}, {}, {}}; !slices.Equal(resolved, want) {
			t.Errorf("resolver got %+v, want the keychain for each auth key and anonymous for none", resolved)
		}
		if !mountKeychain[ref] {
			t.Errorf("MountEnv.Keychain for authenticated %s was nil, want non-nil", ref)
		}
		if mountKeychain[anonRef] {
			t.Errorf("MountEnv.Keychain for anonymous %s was non-nil, want nil", anonRef)
		}
		if len(renewed) != 1 || renewed[0] != ref {
			t.Errorf("renewed %q after one tick, want only %s once (not %s)", renewed, ref, anonRef)
		}
		renewed = nil
		mu.Unlock()

		release(t, d, "a")
		release(t, d, "b")
		release(t, d, "c")
		release(t, d, "anon")
		time.Sleep(time.Minute)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if len(renewed) != 0 {
			t.Errorf("renewed %+v after the last release, want nothing", renewed)
		}
	})
}

type testNetErr struct{}

func (testNetErr) Error() string   { return "network timeout" }
func (testNetErr) Timeout() bool   { return true }
func (testNetErr) Temporary() bool { return true }

// A self-renewing driver declines an image its own keychain cannot read, while
// preserving cancellation, network, and non-auth HTTP errors as transient.
func TestDriverSelfRenewalDeclinesUnreadableImage(t *testing.T) {
	for _, tc := range []struct {
		name             string
		err              error
		wantNotSupported bool
	}{
		{name: "keychain denied", err: errors.New("denied"), wantNotSupported: true},
		{name: "registry 401", err: &transport.Error{StatusCode: http.StatusUnauthorized}, wantNotSupported: true},
		{name: "registry 403", err: &transport.Error{StatusCode: http.StatusForbidden}, wantNotSupported: true},
		{name: "context canceled", err: context.Canceled, wantNotSupported: false},
		{name: "deadline exceeded", err: context.DeadlineExceeded, wantNotSupported: false},
		{name: "network error", err: testNetErr{}, wantNotSupported: false},
		{name: "registry 500", err: &transport.Error{StatusCode: http.StatusInternalServerError}, wantNotSupported: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := newTestDriver(t,
				WithImageResolver(func(context.Context, string, authn.Keychain, *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
					return "", nil, nil, nil, tc.err
				}),
				WithSelfRenewal(time.Minute),
				WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }))
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/private:v1", HolderID: "a", AuthKey: testAuthKey})
			if got := errors.Is(err, client.ErrNotSupported); got != tc.wantNotSupported {
				t.Errorf("PrepareImage = %v (ErrNotSupported=%v), want ErrNotSupported=%v", err, got, tc.wantNotSupported)
			}
		})
	}
}
