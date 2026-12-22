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

package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
)

type staticKeychain struct{ username, password string }

func (k staticKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return authn.FromConfig(authn.AuthConfig{Username: k.username, Password: k.password}), nil
}

var errKeychain = errors.New("credential provider failed")

type failingKeychain struct{}

func (failingKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nil, errKeychain
}

func readDockerConfig(t *testing.T, path string) dockerConfigFile {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cfg dockerConfigFile
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	return cfg
}

func TestDockerConfigSyncer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "docker", "config.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"auths":{"other.example.com":{"auth":"b3RoZXI="}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newDockerConfigSyncer(path)
	syncCreds := func(keychain authn.Keychain, ref string, auth *client.AuthConfig, force bool) {
		t.Helper()
		if err := s.Sync(t.Context(), keychain, ref, auth, force); err != nil {
			t.Fatalf("Sync(%s): %v", ref, err)
		}
	}

	syncCreds(nil, "gcr.io/proj/app:v1", &client.AuthConfig{Username: "_token", Password: "secret"}, false)
	cfg := readDockerConfig(t, path)
	wantAuth := base64.StdEncoding.EncodeToString([]byte("_token:secret"))
	if got := cfg.Auths["gcr.io"]; got.Username != "_token" || got.Auth != wantAuth {
		t.Errorf("gcr.io entry = %+v, want username _token and auth %s", got, wantAuth)
	}
	if _, ok := cfg.Auths["other.example.com"]; !ok {
		t.Errorf("entry for other.example.com was dropped: %+v", cfg.Auths)
	}

	// The same credentials again within the TTL skip the write.
	if err := os.WriteFile(path, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	syncCreds(nil, "gcr.io/proj/app:v1", &client.AuthConfig{Username: "_token", Password: "secret"}, false)
	if cfg := readDockerConfig(t, path); len(cfg.Auths) != 0 {
		t.Errorf("Sync rewrote unchanged credentials: %+v", cfg.Auths)
	}

	// force writes them anyway.
	syncCreds(nil, "gcr.io/proj/app:v1", &client.AuthConfig{Username: "_token", Password: "secret"}, true)
	if cfg := readDockerConfig(t, path); cfg.Auths["gcr.io"].Username != "_token" {
		t.Errorf("forced Sync did not write credentials: %+v", cfg.Auths)
	}

	// Without request credentials, the keychain supplies them.
	syncCreds(staticKeychain{"kc-user", "kc-pass"}, "us-docker.pkg.dev/proj/repo/app:v1", nil, false)
	if got := readDockerConfig(t, path).Auths["us-docker.pkg.dev"]; got.Username != "kc-user" || got.Password != "kc-pass" {
		t.Errorf("us-docker.pkg.dev entry = %+v, want keychain credentials", got)
	}

	// Scheme/path ServerAddress variants normalize to the same host key.
	syncCreds(nil, "us-docker.pkg.dev/proj/repo/app:v1", &client.AuthConfig{
		Username:      "u-new",
		Password:      "p-new",
		ServerAddress: "https://us-docker.pkg.dev/v2/",
	}, true)
	cfg = readDockerConfig(t, path)
	if got := cfg.Auths["us-docker.pkg.dev"]; got.Username != "u-new" || got.Password != "p-new" {
		t.Errorf("normalized us-docker.pkg.dev entry = %+v, want u-new/p-new", got)
	}
	if _, dup := cfg.Auths["https://us-docker.pkg.dev/v2/"]; dup {
		t.Errorf("unnormalized ServerAddress key written: %+v", cfg.Auths)
	}

	// Mismatched ServerAddress does not override the host parsed from imageRef.
	syncCreds(nil, "us-docker.pkg.dev/proj/repo/app:v1", &client.AuthConfig{
		Username:      "u-ref",
		Password:      "p-ref",
		ServerAddress: "https://wrong.example.com/",
	}, true)
	cfg = readDockerConfig(t, path)
	if got := cfg.Auths["us-docker.pkg.dev"]; got.Username != "u-ref" || got.Password != "p-ref" {
		t.Errorf("us-docker.pkg.dev entry = %+v, want u-ref/p-ref", got)
	}
	if _, wrong := cfg.Auths["wrong.example.com"]; wrong {
		t.Errorf("mismatched ServerAddress wrote wrong.example.com entry: %+v", cfg.Auths)
	}

	// Docker Hub refs and scheme variants normalize to https://index.docker.io/v1/.
	syncCreds(nil, "library/alpine:latest", &client.AuthConfig{Username: "hub-u", Password: "hub-p", ServerAddress: "https://index.docker.io/v1"}, true)
	if got := readDockerConfig(t, path).Auths[dockerHubAuthKey]; got.Username != "hub-u" || got.Password != "hub-p" {
		t.Errorf("%s entry = %+v, want hub-u/hub-p", dockerHubAuthKey, got)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("config.json mode = (%o, %v), want 0600", info.Mode().Perm(), err)
	}
	if info, err := os.Stat(filepath.Dir(path)); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("docker dir mode = (%o, %v), want 0700", info.Mode().Perm(), err)
	}
}

func TestDockerConfigSyncerAuthFieldDecoding(t *testing.T) {
	jsonKey := `{"type":"service_account","project_id":"demo"}`
	for _, tc := range []struct {
		name     string
		auth     *client.AuthConfig
		wantUser string
		wantPass string
	}{
		{
			name:     "padded_json_key_with_colons",
			auth:     &client.AuthConfig{Auth: base64.StdEncoding.EncodeToString([]byte("_json_key:" + jsonKey))},
			wantUser: "_json_key",
			wantPass: jsonKey,
		},
		{
			name:     "unpadded_base64",
			auth:     &client.AuthConfig{Auth: base64.RawStdEncoding.EncodeToString([]byte("oauth2accesstoken:tok-1"))},
			wantUser: "oauth2accesstoken",
			wantPass: "tok-1",
		},
		{
			name: "username_only_falls_back_to_auth",
			auth: &client.AuthConfig{
				Username: "stale-user",
				Auth:     base64.StdEncoding.EncodeToString([]byte("auth-user:auth-pass")),
			},
			wantUser: "auth-user",
			wantPass: "auth-pass",
		},
		{
			name: "password_only_falls_back_to_auth",
			auth: &client.AuthConfig{
				Password: "stale-pass",
				Auth:     base64.StdEncoding.EncodeToString([]byte("auth-user:auth-pass")),
			},
			wantUser: "auth-user",
			wantPass: "auth-pass",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := newDockerConfigSyncer(path).Sync(t.Context(), nil, "us-docker.pkg.dev/p/r/img:v1", tc.auth, true); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			got := readDockerConfig(t, path).Auths["us-docker.pkg.dev"]
			wantEncoded := base64.StdEncoding.EncodeToString([]byte(tc.wantUser + ":" + tc.wantPass))
			if got.Username != tc.wantUser || got.Password != tc.wantPass || got.Auth != wantEncoded {
				t.Errorf("entry = %+v, want user=%q pass=%q auth=%q", got, tc.wantUser, tc.wantPass, wantEncoded)
			}
		})
	}
}

func TestDockerConfigSyncerDeclinesUnsupportedCreds(t *testing.T) {
	for _, tc := range []struct {
		name string
		auth *client.AuthConfig
	}{
		{name: "identity_token_only", auth: &client.AuthConfig{IdentityToken: "id-tok"}},
		{name: "registry_token_only", auth: &client.AuthConfig{RegistryToken: "reg-tok"}},
		{name: "username_without_password", auth: &client.AuthConfig{Username: "user"}},
		{name: "malformed_base64_auth", auth: &client.AuthConfig{Auth: "!!!not-base64!!!"}},
		{name: "auth_missing_colon", auth: &client.AuthConfig{Auth: base64.StdEncoding.EncodeToString([]byte("nocolon"))}},
		{name: "auth_empty_password", auth: &client.AuthConfig{Auth: base64.StdEncoding.EncodeToString([]byte("user:"))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			err := newDockerConfigSyncer(path).Sync(t.Context(), nil, "us-docker.pkg.dev/p/r/img:v1", tc.auth, true)
			if !errors.Is(err, plugin.ErrCredentialsNotSupported) {
				t.Fatalf("Sync err = %v, want plugin.ErrCredentialsNotSupported", err)
			}
			if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
				t.Errorf("config.json written on unsupported creds (err=%v)", statErr)
			}
		})
	}
}

func TestDockerConfigSyncerResetsCorruptConfig(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial string
	}{
		{name: "whitespace_only", initial: " \n\t "},
		{name: "corrupt_json", initial: "{not valid json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.initial), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := newDockerConfigSyncer(path).Sync(t.Context(), nil, "gcr.io/p/img:v1", &client.AuthConfig{Username: "u", Password: "p"}, true); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if got := readDockerConfig(t, path).Auths["gcr.io"]; got.Username != "u" || got.Password != "p" {
				t.Errorf("gcr.io entry = %+v, want u/p", got)
			}
		})
	}
}

func TestDockerConfigSyncerConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	s := newDockerConfigSyncer(path)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ref := fmt.Sprintf("reg-%d.example.com/app:v1", i)
			if err := s.Sync(t.Context(), nil, ref, &client.AuthConfig{Username: "u", Password: fmt.Sprintf("p-%d", i)}, true); err != nil {
				t.Errorf("Sync(%s): %v", ref, err)
			}
		}(i)
	}
	wg.Wait()
	if got := len(readDockerConfig(t, path).Auths); got != 8 {
		t.Errorf("got %d registry entries, want 8", got)
	}
}

func TestDockerConfigSyncerAnonymous(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := newDockerConfigSyncer(path).Sync(t.Context(), authn.NewMultiKeychain(), "example.com/app:v1", nil, true); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("config written for an anonymous image (err=%v)", err)
	}
}

func TestDockerConfigSyncerClearsStaleEntryOnAnonymous(t *testing.T) {
	path := filepath.Join(t.TempDir(), "docker", "config.json")
	s := newDockerConfigSyncer(path)
	if err := s.Sync(t.Context(), nil, "us-docker.pkg.dev/proj/private:v1", &client.AuthConfig{Username: "u1", Password: "p1"}, true); err != nil {
		t.Fatalf("Sync private: %v", err)
	}
	if err := s.Sync(t.Context(), nil, "other.example.com/app:v1", &client.AuthConfig{Username: "u2", Password: "p2"}, true); err != nil {
		t.Fatalf("Sync other: %v", err)
	}

	// Anonymous pull on us-docker.pkg.dev clears its stale entry while keeping other hosts.
	if err := s.Sync(t.Context(), nil, "us-docker.pkg.dev/proj/public:v1", nil, false); err != nil {
		t.Fatalf("Sync anonymous: %v", err)
	}
	cfg := readDockerConfig(t, path)
	if _, ok := cfg.Auths["us-docker.pkg.dev"]; ok {
		t.Errorf("us-docker.pkg.dev entry remained after anonymous pull: %+v", cfg.Auths)
	}
	if got := cfg.Auths["other.example.com"]; got.Username != "u2" || got.Password != "p2" {
		t.Errorf("other.example.com entry = %+v, want u2/p2 preserved", got)
	}

	// A subsequent non-forced Sync with the previous credentials rewrites them
	// because clearing invalidated the in-memory cache for that host.
	if err := s.Sync(t.Context(), nil, "us-docker.pkg.dev/proj/private:v1", &client.AuthConfig{Username: "u1", Password: "p1"}, false); err != nil {
		t.Fatalf("Sync private again: %v", err)
	}
	if got := readDockerConfig(t, path).Auths["us-docker.pkg.dev"]; got.Username != "u1" || got.Password != "p1" {
		t.Errorf("us-docker.pkg.dev after re-sync = %+v, want u1/p1", got)
	}

	// Keychain returning authn.Anonymous also clears the host entry.
	if err := s.Sync(t.Context(), authn.NewMultiKeychain(), "us-docker.pkg.dev/proj/public:v1", nil, false); err != nil {
		t.Fatalf("Sync anonymous keychain: %v", err)
	}
	if _, ok := readDockerConfig(t, path).Auths["us-docker.pkg.dev"]; ok {
		t.Errorf("us-docker.pkg.dev entry remained after anonymous keychain pull")
	}
}

// Sync returns its failures, so a refresh can report them.
func TestDockerConfigSyncerErrors(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name     string
		path     string
		ref      string
		keychain authn.Keychain
		auth     *client.AuthConfig
	}{
		{name: "keychain_fails", path: filepath.Join(dir, "config.json"), ref: "gcr.io/proj/app:v1", keychain: failingKeychain{}},
		{name: "invalid_ref_without_server", path: filepath.Join(dir, "config.json"), ref: "INVALID::REF", auth: &client.AuthConfig{Username: "u", Password: "p"}},
		{name: "config_path_is_directory", path: dir, ref: "gcr.io/proj/app:v1", auth: &client.AuthConfig{Username: "u", Password: "p"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := newDockerConfigSyncer(tc.path).Sync(t.Context(), tc.keychain, tc.ref, tc.auth, true); err == nil {
				t.Error("Sync succeeded, want an error")
			}
		})
	}
}
