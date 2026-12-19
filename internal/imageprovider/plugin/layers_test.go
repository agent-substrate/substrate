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
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// authenticator passes every field, so go-containerregistry exchanges an
// identity token instead of sending it as a bearer token.
func TestAuthenticator(t *testing.T) {
	if a := authenticator(&client.AuthConfig{ServerAddress: "example.com"}); a != nil {
		t.Errorf("authenticator without credentials = %v, want nil", a)
	}
	for _, c := range []client.AuthConfig{
		{Username: "u", Password: "p"},
		{Auth: "dTpw"},
		{IdentityToken: "id"},
		{RegistryToken: "reg"},
	} {
		got, err := authenticator(&c).Authorization()
		if err != nil {
			t.Fatal(err)
		}
		want := authn.AuthConfig{Username: c.Username, Password: c.Password, Auth: c.Auth, IdentityToken: c.IdentityToken, RegistryToken: c.RegistryToken}
		if *got != want {
			t.Errorf("authenticator(%+v) = %+v, want %+v", c, *got, want)
		}
	}
}

func TestSanitizePathKey(t *testing.T) {
	long := "us-central1-docker.pkg.dev/project/repo/very-long-image-name-for-a-benchmark-suite/eval.x86_64.some-project_1776_some-project-14141@sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		name string
		ref  string
	}{
		{"short", "busybox@sha256:" + strings.Repeat("b", 64)},
		{"long", long},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizePathKey(tc.ref)
			if len(got) != 32 {
				t.Errorf("SanitizePathKey(%q) = %q, want 32 characters", tc.ref, got)
			}
			if strings.ContainsAny(got, "/:@") {
				t.Errorf("SanitizePathKey(%q) = %q, has path separators", tc.ref, got)
			}
			if got == SanitizePathKey(tc.ref+"x") {
				t.Errorf("SanitizePathKey gave %q for two different refs", got)
			}
		})
	}
}

func TestComputeChainIDs(t *testing.T) {
	a := "sha256:" + strings.Repeat("a", 64)
	b := "sha256:" + strings.Repeat("b", 64)
	// sha256("<a> <b>"), the OCI ChainID of [a, b].
	ab := "sha256:ccd722928bd92476ba1745586fed6e45a102504185ad88cd89e01ff116fd146c"
	got := ComputeChainIDs([]string{a, b})
	want := []ChainInfo{{ChainID: a}, {ChainID: ab, ParentChainID: a}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("ComputeChainIDs = %+v, want %+v", got, want)
	}
}

func TestCanonicalImageRef(t *testing.T) {
	digest := "sha256:" + strings.Repeat("c", 64)
	for _, tc := range []struct {
		ref, digest, want string
	}{
		{"example.com/app:v1", digest, "example.com/app@" + digest},
		{"example.com/app@" + digest, "sha256:other", "example.com/app@sha256:other"},
		{"example.com/app:v1@" + digest, "sha256:other", "example.com/app@sha256:other"},
		{"example.com/app:v1@" + digest, "", "example.com/app@" + digest},
		{"alpine@" + digest, "", "index.docker.io/library/alpine@" + digest},
		{"example.com/app:v1", "", "example.com/app:v1"},
		{"busybox", "", "index.docker.io/library/busybox:latest"},
		{"busybox:latest", "", "index.docker.io/library/busybox:latest"},
		{"docker.io/library/busybox:latest", "", "index.docker.io/library/busybox:latest"},
		{"busybox", digest, "index.docker.io/library/busybox@" + digest},
		{"INVALID::REF", "", "INVALID::REF"},
	} {
		if got := CanonicalImageRef(tc.ref, tc.digest); got != tc.want {
			t.Errorf("CanonicalImageRef(%q, %q) = %q, want %q", tc.ref, tc.digest, got, tc.want)
		}
	}
}

type trackingKeychain struct {
	auth   authn.Authenticator
	called atomic.Bool
}

func (k *trackingKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	k.called.Store(true)
	return k.auth, nil
}

// RemoteOptions uses authConfig when non-nil (resolving anonymously on an empty
// AuthConfig without falling back to keychain), else keychain, else anonymous.
func TestRemoteOptions(t *testing.T) {
	for _, tc := range []struct {
		name           string
		withKeychain   bool
		authConfig     *client.AuthConfig
		wantAuthHeader string
		wantKeychain   bool
	}{
		{
			name: "anonymous when both nil",
		},
		{
			name:           "keychain when authConfig nil",
			withKeychain:   true,
			wantAuthHeader: "Basic a2M6c2VjcmV0", // kc:secret
			wantKeychain:   true,
		},
		{
			name:         "non-nil empty authConfig blocks keychain fallback",
			withKeychain: true,
			authConfig:   &client.AuthConfig{},
		},
		{
			name:           "explicit authConfig overrides keychain",
			withKeychain:   true,
			authConfig:     &client.AuthConfig{Username: "u", Password: "p"},
			wantAuthHeader: "Basic dTpw", // u:p
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotAuth string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/" {
					w.Header().Set("Docker-Distribution-API-Version", "registry/2.0")
					w.WriteHeader(http.StatusOK)
					return
				}
				gotAuth = r.Header.Get("Authorization")
				w.WriteHeader(http.StatusNotFound)
			}))
			defer srv.Close()

			u, err := url.Parse(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := name.ParseReference(u.Host+"/app:v1", name.Insecure)
			if err != nil {
				t.Fatal(err)
			}
			var kc authn.Keychain
			var tracker *trackingKeychain
			if tc.withKeychain {
				tracker = &trackingKeychain{auth: authn.FromConfig(authn.AuthConfig{Username: "kc", Password: "secret"})}
				kc = tracker
			}
			opts := append(RemoteOptions(t.Context(), kc, tc.authConfig), remote.WithTransport(srv.Client().Transport))
			_, _ = remote.Get(ref, opts...)

			if gotAuth != tc.wantAuthHeader {
				t.Errorf("Authorization header = %q, want %q", gotAuth, tc.wantAuthHeader)
			}
			if tracker != nil && tracker.called.Load() != tc.wantKeychain {
				t.Errorf("keychain.Resolve called = %v, want %v", tracker.called.Load(), tc.wantKeychain)
			}
		})
	}
}
