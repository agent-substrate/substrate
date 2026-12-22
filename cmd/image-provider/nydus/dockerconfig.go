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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
)

const (
	// dockerCredsCacheTTL is how long Sync skips rewriting unchanged
	// credentials for a registry when force is false.
	dockerCredsCacheTTL = 5 * time.Minute

	// dockerHubAuthKey is the key containerd-nydus-grpc's DockerProvider looks
	// up in config.json for Docker Hub images.
	dockerHubAuthKey = "https://index.docker.io/v1/"
)

type dockerConfigFile struct {
	Auths map[string]dockerAuthEntry `json:"auths"`
}

type dockerAuthEntry struct {
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	Auth     string `json:"auth,omitempty"`
}

type pushedDockerCreds struct {
	digest   [32]byte
	pushedAt time.Time
}

// dockerConfigSyncer writes registry credentials into a Docker config.json
// that containerd-nydus-grpc reads through DOCKER_CONFIG. Docker config.json
// holds one entry per registry host.
type dockerConfigSyncer struct {
	path string
	mu   sync.Mutex
	sent map[string]pushedDockerCreds
}

// newDockerConfigSyncer returns a dockerConfigSyncer that writes configPath.
func newDockerConfigSyncer(configPath string) *dockerConfigSyncer {
	return &dockerConfigSyncer{
		path: configPath,
		sent: make(map[string]pushedDockerCreds),
	}
}

// Sync resolves the credentials for imageRef from reqAuth, or from keychain
// when reqAuth has none, and writes them to the config file. Unless force is
// set, it skips the write when it wrote the same credentials for the
// registry within dockerCredsCacheTTL. Anonymous pulls clear any stale entry
// for that registry host from an existing config file without creating one.
// It returns an error wrapping plugin.ErrCredentialsNotSupported when
// credentials lack a usable username and password (such as token-only or
// malformed Auth values).
func (s *dockerConfigSyncer) Sync(ctx context.Context, keychain authn.Keychain, imageRef string, reqAuth *client.AuthConfig, force bool) error {
	if s.path == "" || imageRef == "" {
		return nil
	}
	serverAddr, entry, err := resolveDockerAuth(keychain, imageRef, reqAuth)
	if err != nil {
		return err
	}
	if entry == nil {
		if serverAddr == "" {
			return nil
		}
		return s.clear(ctx, serverAddr)
	}
	digest := sha256.Sum256([]byte(strings.Join([]string{
		serverAddr,
		entry.Username,
		entry.Password,
		entry.Auth,
	}, "\x00")))
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.sent[serverAddr]; ok && !force && prev.digest == digest && now.Sub(prev.pushedAt) < dockerCredsCacheTTL {
		return nil
	}
	if err := s.write(ctx, serverAddr, entry); err != nil {
		return fmt.Errorf("writing registry credentials for %s to %s: %w", serverAddr, s.path, err)
	}
	for host, p := range s.sent {
		if now.Sub(p.pushedAt) >= dockerCredsCacheTTL {
			delete(s.sent, host)
		}
	}
	s.sent[serverAddr] = pushedDockerCreds{digest: digest, pushedAt: now}
	slog.InfoContext(ctx, "Wrote registry credentials to docker config",
		slog.String("path", s.path),
		slog.String("image", imageRef),
		slog.String("server", serverAddr))
	return nil
}

// clear removes serverAddr from an existing config file so stale or expired
// credentials for that host do not break anonymous pulls of public repos.
func (s *dockerConfigSyncer) clear(ctx context.Context, serverAddr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sent, serverAddr)
	b, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading docker config %s to clear %s: %w", s.path, serverAddr, err)
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	var cfg dockerConfigFile
	if err := json.Unmarshal(b, &cfg); err != nil {
		slog.WarnContext(ctx, "Ignoring unreadable docker config while clearing credentials",
			slog.String("path", s.path), slog.String("server", serverAddr), slog.Any("err", err))
		return nil
	}
	if _, ok := cfg.Auths[serverAddr]; !ok {
		return nil
	}
	delete(cfg.Auths, serverAddr)
	if err := s.writeConfigAtomic(filepath.Dir(s.path), cfg); err != nil {
		return fmt.Errorf("clearing registry credentials for %s in %s: %w", serverAddr, s.path, err)
	}
	slog.InfoContext(ctx, "Cleared stale registry credentials from docker config",
		slog.String("path", s.path),
		slog.String("server", serverAddr))
	return nil
}

// write sets the entry for serverAddr in the config file and keeps the other
// entries. It writes to a private temp file, fsyncs it, and renames it into
// place atomically.
func (s *dockerConfigSyncer) write(ctx context.Context, serverAddr string, entry *dockerAuthEntry) error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return err
	}
	var cfg dockerConfigFile
	b, err := os.ReadFile(s.path)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	case len(bytes.TrimSpace(b)) > 0:
		if err := json.Unmarshal(b, &cfg); err != nil {
			slog.WarnContext(ctx, "Resetting unreadable docker config file",
				slog.String("path", s.path), slog.Any("err", err))
			cfg = dockerConfigFile{}
		}
	}
	if cfg.Auths == nil {
		cfg.Auths = make(map[string]dockerAuthEntry)
	}
	cfg.Auths[serverAddr] = *entry
	return s.writeConfigAtomic(dir, cfg)
}

func (s *dockerConfigSyncer) writeConfigAtomic(dir string, cfg dockerConfigFile) error {
	out, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".config.json.*")
	if err != nil {
		return err
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := f.Write(out); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// normalizeDockerAuthKey canonicalizes a registry address (stripping scheme
// and path) and maps Docker Hub aliases to dockerHubAuthKey so
// containerd-nydus-grpc's DockerProvider does not see duplicate host keys.
func normalizeDockerAuthKey(serverAddr string) string {
	host := strings.TrimSpace(serverAddr)
	host = strings.TrimPrefix(host, "https://")
	host = strings.TrimPrefix(host, "http://")
	if idx := strings.IndexByte(host, '/'); idx >= 0 {
		host = host[:idx]
	}
	host = strings.ToLower(host)
	switch host {
	case "docker.io", "index.docker.io", "registry-1.docker.io":
		return dockerHubAuthKey
	default:
		return host
	}
}

// decodeAuthField decodes a Docker config base64(username:password) Auth value.
func decodeAuthField(raw string) (username, password string, err error) {
	raw = strings.TrimSpace(raw)
	var decoded []byte
	if strings.HasSuffix(raw, "=") {
		decoded, err = base64.StdEncoding.DecodeString(raw)
	} else {
		decoded, err = base64.RawStdEncoding.DecodeString(raw)
	}
	if err != nil {
		return "", "", err
	}
	user, pass, ok := strings.Cut(string(decoded), ":")
	if !ok {
		return "", "", errors.New("expected username:password")
	}
	return user, pass, nil
}

// toDockerAuthEntry normalizes cfg into a username/password entry that
// containerd-nydus-grpc accepts in config.json. containerd-nydus-grpc ignores
// IdentityToken/RegistryToken entries and uses standard padded base64 decoding.
func toDockerAuthEntry(cfg authn.AuthConfig) (*dockerAuthEntry, error) {
	username, password := cfg.Username, cfg.Password
	if (username == "" || password == "") && cfg.Auth != "" {
		var err error
		username, password, err = decodeAuthField(cfg.Auth)
		if err != nil {
			return nil, fmt.Errorf("decoding registry auth field: %v: %w", err, plugin.ErrCredentialsNotSupported)
		}
	}
	if username == "" || password == "" {
		return nil, fmt.Errorf("containerd-nydus-grpc requires username and password credentials: %w", plugin.ErrCredentialsNotSupported)
	}
	return &dockerAuthEntry{
		Username: username,
		Password: password,
		Auth:     base64.StdEncoding.EncodeToString([]byte(username + ":" + password)),
	}, nil
}

// resolveDockerAuth returns the registry host and config entry for refStr.
// It returns a nil entry (with the normalized registry host when refStr parses)
// when there are no credentials, an error wrapping
// plugin.ErrCredentialsNotSupported for unsupported credential types, and an
// error when ref parsing or the keychain fails.
func resolveDockerAuth(keychain authn.Keychain, refStr string, reqAuth *client.AuthConfig) (string, *dockerAuthEntry, error) {
	ref, parseErr := name.ParseReference(refStr)
	var serverAddr string
	if parseErr == nil {
		serverAddr = ref.Context().RegistryStr()
	}
	var cfg authn.AuthConfig
	switch {
	case !reqAuth.Empty():
		if serverAddr == "" {
			if reqAuth.ServerAddress != "" {
				serverAddr = reqAuth.ServerAddress
			} else {
				return "", nil, fmt.Errorf("parsing image reference %q: %w", refStr, parseErr)
			}
		}
		cfg = authn.AuthConfig{
			Username:      reqAuth.Username,
			Password:      reqAuth.Password,
			Auth:          reqAuth.Auth,
			IdentityToken: reqAuth.IdentityToken,
			RegistryToken: reqAuth.RegistryToken,
		}
	case keychain != nil:
		if parseErr != nil {
			return "", nil, fmt.Errorf("parsing image reference %q: %w", refStr, parseErr)
		}
		a, err := keychain.Resolve(ref.Context())
		if err != nil {
			return "", nil, fmt.Errorf("resolving registry credentials for %s: %w", ref.Context(), err)
		}
		if a == authn.Anonymous {
			return normalizeDockerAuthKey(serverAddr), nil, nil
		}
		resolved, err := a.Authorization()
		if err != nil {
			return "", nil, fmt.Errorf("reading registry credentials for %s: %w", ref.Context(), err)
		}
		if resolved.Username == "" && resolved.Password == "" && resolved.Auth == "" && resolved.IdentityToken == "" && resolved.RegistryToken == "" {
			return normalizeDockerAuthKey(serverAddr), nil, nil
		}
		cfg = *resolved
	default:
		if serverAddr != "" {
			serverAddr = normalizeDockerAuthKey(serverAddr)
		}
		return serverAddr, nil, nil
	}
	serverAddr = normalizeDockerAuthKey(serverAddr)
	if serverAddr == "" {
		return "", nil, fmt.Errorf("empty registry address for %q", refStr)
	}
	entry, err := toDockerAuthEntry(cfg)
	if err != nil {
		return "", nil, err
	}
	return serverAddr, entry, nil
}
