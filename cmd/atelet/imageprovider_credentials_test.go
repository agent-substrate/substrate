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
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
	providermock "go.ate.dev/substrate/internal/imageprovider/client/mock"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
)

// refreshedKeys returns the auth keys of the mock's SetCredentials calls and
// clears them.
func refreshedKeys(m *providermock.Client) []string {
	var keys []string
	for _, r := range m.SetCredentialsCalls {
		keys = append(keys, r.AuthKey)
	}
	m.SetCredentialsCalls = nil
	slices.Sort(keys)
	return keys
}

// setCredentialsAnswer returns a SetCredentialsFunc that answers r.
func setCredentialsAnswer(r imageprovider.AuthRefresh, err error) func(context.Context, *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
	return func(context.Context, *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
		if err != nil {
			return nil, err
		}
		return &providerclient.SetCredentialsResult{Generation: 1, AuthRefresh: r}, nil
	}
}

func TestRefreshProviderAuth(t *testing.T) {
	actorsDir := t.TempDir()
	// Each actor's images have their own auth key, registry.example/<actor>.
	for _, actor := range []string{"lazy", "eager", "unknown", "failing"} {
		writeTestBundle(t, actorsDir, actor, "main", &imagecache.OverlaySpec{
			ImageRef: "registry.example/" + actor + ":1", ImageDigest: "sha256:aaa", HolderID: actor + "/main", AuthKey: "registry.example/" + actor, LowerDirs: []string{"/plugin/0"},
		})
	}
	// A second holder with the auth key of lazy/main shares its refresh.
	writeTestBundle(t, actorsDir, "lazy", "sidecar", &imagecache.OverlaySpec{
		ImageRef: "registry.example/lazy:2", ImageDigest: "sha256:bbb", HolderID: "lazy/sidecar", AuthKey: "registry.example/lazy", LowerDirs: []string{"/plugin/1"},
	})
	// An anonymous/public holder has an empty AuthKey and is never refreshed.
	writeTestBundle(t, actorsDir, "anon", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/anon:1", ImageDigest: "sha256:ccc", HolderID: "anon/main", LowerDirs: []string{"/plugin/2"},
	})
	// An image from the cache has no holder and is never refreshed.
	writeTestBundle(t, actorsDir, "cached", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/cached:1", ImageDigest: "sha256:aaa", StoreLayers: []string{"/cache/aaa"},
	})
	key := func(actor string) string { return "registry.example/" + actor }

	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider}
	s.providerAuth.prepared(key("lazy"), imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED)
	s.providerAuth.prepared(key("eager"), imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)
	s.providerAuth.prepared(key("failing"), imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED)
	s.providerCreds.add(key("eager"))
	provider.SetCredentialsFunc = func(_ context.Context, req *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
		// The image of the holder with the lowest holder ID.
		if want := req.AuthKey + ":1"; req.ImageRef != want {
			t.Errorf("SetCredentials image = %q, want %q", req.ImageRef, want)
		}
		if req.AuthConfig != nil {
			t.Errorf("SetCredentials AuthConfig = %+v, want nil so the client keychain resolves it", req.AuthConfig)
		}
		switch req.AuthKey {
		case key("failing"):
			return nil, errors.New("credential provider failed")
		case key("unknown"):
			return &providerclient.SetCredentialsResult{Generation: 1, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED}, nil
		}
		return &providerclient.SetCredentialsResult{Generation: 1, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED}, nil
	}

	// The first pass refreshes each auth key once, skips those that need no
	// refresh and learns the mode of the unknown one.
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got, want := refreshedKeys(provider), []string{key("failing"), key("lazy"), key("unknown")}; !slices.Equal(got, want) {
		t.Errorf("first pass refreshed %v, want %v", got, want)
	}
	// The next PrepareImage with a refreshed auth key needs no
	// SetCredentials.
	if !s.providerCreds.has(key("lazy")) || s.providerCreds.has(key("failing")) {
		t.Error("refresh pass did not record exactly the auth keys whose credentials it set")
	}
	// The second pass skips the one that needs no refresh, and retries the
	// failure.
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got, want := refreshedKeys(provider), []string{key("failing"), key("lazy")}; !slices.Equal(got, want) {
		t.Errorf("second pass refreshed %v, want %v", got, want)
	}
	// An auth key the plugin reports needing credentials kicks a pass that
	// refreshes it, and the next PrepareImage with it sets them first.
	provider.InstanceID = "instance-1"
	provider.AuthKeysNeedingCredentials = []string{key("eager")}
	refreshNow := make(chan struct{}, 1)
	s.checkImageProvider(t.Context(), actorsDir, &providerCheck{instanceID: "instance-1", lastReconcile: time.Now()}, time.Now(), refreshNow)
	select {
	case <-refreshNow:
	default:
		t.Error("no refresh kicked for auth keys needing credentials")
	}
	if s.providerCreds.has(key("eager")) {
		t.Error("auth key needing credentials still recorded as set")
	}
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got, want := refreshedKeys(provider), []string{key("eager"), key("failing"), key("lazy")}; !slices.Equal(got, want) {
		t.Errorf("pass after the plugin needed credentials refreshed %v, want %v", got, want)
	}

	// A plugin without SetCredentials gets no more refreshes until it
	// reports a new instance_id.
	provider.SetCredentialsFunc = setCredentialsAnswer(imageprovider.AuthRefresh_AUTH_REFRESH_UNSPECIFIED, providerclient.ErrNotSupported)
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got := refreshedKeys(provider); len(got) != 1 {
		t.Errorf("pass against a plugin without SetCredentials refreshed %v, want one attempt", got)
	}
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got := refreshedKeys(provider); len(got) != 0 {
		t.Errorf("refreshed %v after the plugin lacked SetCredentials, want nothing", got)
	}
	s.providerAuth.clearUnsupported()
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got := refreshedKeys(provider); len(got) != 1 {
		t.Errorf("refreshed %v after clearUnsupported, want one attempt", got)
	}
}

// An auth key without credentials, such as a public repository, is not a
// failure, and is tried again on the next pass.
func TestRefreshProviderAuthNoCredentials(t *testing.T) {
	actorsDir := t.TempDir()
	for _, actor := range []string{"public", "failing"} {
		writeTestBundle(t, actorsDir, actor, "main", &imagecache.OverlaySpec{
			ImageRef: "registry.example/" + actor + ":1", ImageDigest: "sha256:aaa", HolderID: actor + "/main", AuthKey: "registry.example/" + actor, LowerDirs: []string{"/plugin/0"},
		})
	}
	inst, reader := newTestInstruments(t)
	provider := providermock.New("nydus")
	provider.SetCredentialsFunc = func(_ context.Context, req *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
		if req.AuthKey == "registry.example/public" {
			return nil, providerclient.ErrNoCredentials
		}
		return nil, fmt.Errorf("calling SetCredentials on image provider: %w", status.Error(codes.Unavailable, "provider down"))
	}
	s := &Atelet{imageProvider: provider, instruments: inst}
	for pass := range 2 {
		s.refreshProviderAuth(t.Context(), actorsDir)
		if got, want := refreshedKeys(provider), []string{"registry.example/failing", "registry.example/public"}; !slices.Equal(got, want) {
			t.Errorf("pass %d refreshed %v, want %v", pass, got, want)
		}
	}
	// Only the two failures of registry.example/failing count, by their
	// gRPC code.
	failures, ok := collectHistogram(t, reader, imageProviderSetCredentialsFailuresMetric).Data.(metricdata.Sum[int64])
	want := attribute.NewSet(ateattr.ImageProviderKey.String("nydus"), ateattr.ErrorTypeKey.String("Unavailable"))
	if !ok || len(failures.DataPoints) != 1 || failures.DataPoints[0].Value != 2 || !failures.DataPoints[0].Attributes.Equals(&want) {
		t.Errorf("%s = %+v, want 2 with %v", imageProviderSetCredentialsFailuresMetric, failures, want.ToSlice())
	}
}

// An unreadable overlay spec does not stop the refresh of the holders the
// other specs record.
func TestRefreshProviderAuthUnreadableSpec(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor-1", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", HolderID: "actor-1/main", AuthKey: "registry.example/app", LowerDirs: []string{"/plugin/app/0"},
	})
	bad := filepath.Join(actorsDir, "actor-2", "bundles", "main")
	if err := os.MkdirAll(bad, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bad, imagecache.OverlaySpecFileName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider}
	s.refreshProviderAuth(t.Context(), actorsDir)
	if got, want := refreshedKeys(provider), []string{"registry.example/app"}; !slices.Equal(got, want) {
		t.Errorf("refreshed %v, want %v", got, want)
	}
}

// authMode returns the recorded mode of authKey, and whether there is one.
func authMode(m *providerAuthModes, authKey string) (imageprovider.AuthRefresh, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.modes[authKey]
	if !ok {
		return imageprovider.AuthRefresh_AUTH_REFRESH_UNSPECIFIED, false
	}
	return e.mode, true
}

// A prepare, a plugin needing credentials or a new instance_id that comes
// while SetCredentials is in flight wins over the answer.
func TestRefreshProviderAuthKeepsNewerAnswers(t *testing.T) {
	const authKey = "registry.example/app"
	for _, tc := range []struct {
		name string
		// during runs while SetCredentials is in flight.
		during          func(m *providerAuthModes)
		answer          imageprovider.AuthRefresh
		answerErr       error
		wantMode        imageprovider.AuthRefresh
		wantUnsupported bool
	}{
		{
			name:     "unchanged auth key takes the answer",
			answer:   imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED,
			wantMode: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED,
		},
		{
			name:     "prepare during the call wins",
			during:   func(m *providerAuthModes) { m.prepared(authKey, imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED) },
			answer:   imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED,
			wantMode: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
		},
		{
			name:     "plugin needing credentials during the call wins",
			during:   func(m *providerAuthModes) { m.require([]string{authKey}) },
			answer:   imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED,
			wantMode: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
		},
		{
			name:      "new instance_id during the call keeps SetCredentials in use",
			during:    func(m *providerAuthModes) { m.clearUnsupported() },
			answerErr: providerclient.ErrNotSupported,
			wantMode:  imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
		},
		{
			name:     "new instance_id during the call wins",
			during:   func(m *providerAuthModes) { m.clearUnsupported() },
			answer:   imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED,
			wantMode: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
		},
		{
			name:            "plugin without SetCredentials",
			answerErr:       providerclient.ErrNotSupported,
			wantMode:        imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
			wantUnsupported: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actorsDir := t.TempDir()
			writeTestBundle(t, actorsDir, "actor", "main", &imagecache.OverlaySpec{
				ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", HolderID: "actor/main", AuthKey: authKey, LowerDirs: []string{"/plugin/app/0"},
			})
			provider := providermock.New("nydus")
			s := &Atelet{imageProvider: provider}
			s.providerAuth.prepared(authKey, imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED)
			answer := setCredentialsAnswer(tc.answer, tc.answerErr)
			provider.SetCredentialsFunc = func(ctx context.Context, req *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
				if tc.during != nil {
					tc.during(&s.providerAuth)
				}
				return answer(ctx, req)
			}

			s.refreshProviderAuth(t.Context(), actorsDir)
			mode, recorded := authMode(&s.providerAuth, authKey)
			if !recorded || mode != tc.wantMode {
				t.Errorf("recorded mode = %v, %v; want %v, true", mode, recorded, tc.wantMode)
			}
			if got := s.providerAuth.unsupported; got != tc.wantUnsupported {
				t.Errorf("unsupported = %v, want %v", got, tc.wantUnsupported)
			}
		})
	}
}

// A refresh pass forgets the auth keys no overlay spec records a holder for.
func TestRefreshProviderAuthForgetsRemovedAuthKeys(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", HolderID: "actor/main", AuthKey: "registry.example/app", LowerDirs: []string{"/plugin/app/0"},
	})
	s := &Atelet{imageProvider: providermock.New("nydus")}
	s.providerAuth.prepared("registry.example/removed", imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)
	s.refreshProviderAuth(t.Context(), actorsDir)
	if _, ok := authMode(&s.providerAuth, "registry.example/removed"); ok {
		t.Errorf("removed auth key still recorded after a refresh pass")
	}
}

// A kick starts a refresh pass right away, without waiting for the ticker.
func TestRunProviderAuthRefreshKick(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", HolderID: "actor/main", AuthKey: "registry.example/app", LowerDirs: []string{"/plugin/app/0"},
	})
	// Unix socket paths are short, so the socket goes in its own temp dir.
	sockDir, err := os.MkdirTemp("", "provider-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "p.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })

	provider := providermock.New("nydus")
	refreshed := make(chan string, 1)
	provider.SetCredentialsFunc = func(_ context.Context, req *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
		refreshed <- req.AuthKey
		return &providerclient.SetCredentialsResult{Generation: 1, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED}, nil
	}
	s := &Atelet{imageProvider: provider}
	ctx, cancel := context.WithCancel(t.Context())
	kick := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runProviderAuthRefresh(ctx, sock, actorsDir, kick)
	}()

	kick <- struct{}{}
	select {
	case got := <-refreshed:
		if got != "registry.example/app" {
			t.Errorf("refreshed auth key %q, want registry.example/app", got)
		}
	case <-t.Context().Done():
		t.Fatal("no refresh after a kick")
	}
	cancel()
	<-done
}

func TestRefreshProviderAuthRewritesLocalhostRegistry(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor", "main", &imagecache.OverlaySpec{
		ImageRef: "localhost:5001/app:1", ImageDigest: "sha256:aaa", HolderID: "actor/main", AuthKey: "kind-registry:5000/app", LowerDirs: []string{"/plugin/app/0"},
	})
	store, err := imagecache.New(t.TempDir(), imagecache.WithLocalhostRegistryReplacement("kind-registry:5000"))
	if err != nil {
		t.Fatal(err)
	}
	provider := providermock.New("nydus")
	provider.SetCredentialsFunc = setCredentialsAnswer(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED, nil)
	s := &Atelet{imageCache: store, imageProvider: provider}
	s.refreshProviderAuth(t.Context(), actorsDir)

	if len(provider.SetCredentialsCalls) != 1 {
		t.Fatalf("SetCredentials calls = %d, want 1", len(provider.SetCredentialsCalls))
	}
	got := provider.SetCredentialsCalls[0]
	if got.AuthKey != "kind-registry:5000/app" || got.ImageRef != "kind-registry:5000/app:1" {
		t.Errorf("SetCredentials = (%q, %q), want (kind-registry:5000/app, kind-registry:5000/app:1)", got.AuthKey, got.ImageRef)
	}
}
