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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/credprovider/v1"
)

func TestParseURI(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		want    SecretRef
		wantErr bool
	}{
		{
			name: "local with key",
			uri:  "ate-secret://k8s.io/default/ns1/example-api/token",
			want: SecretRef{Namespace: "ns1", Name: "example-api", Key: "token"},
		},
		{
			// Stored policies may still use these, so they keep resolving.
			name: "uppercase scheme",
			uri:  "ATE-SECRET://k8s.io/default/ns1/example-api/token",
			want: SecretRef{Namespace: "ns1", Name: "example-api", Key: "token"},
		},
		{
			name: "empty fragment",
			uri:  "ate-secret://k8s.io/default/ns1/example-api/token#",
			want: SecretRef{Namespace: "ns1", Name: "example-api", Key: "token"},
		},
		{name: "empty query", uri: "ate-secret://k8s.io/default/ns1/example-api/token?", wantErr: true},
		{name: "dot segment", uri: "ate-secret://k8s.io/default/../example-api/token", wantErr: true},
		{name: "dot key", uri: "ate-secret://k8s.io/default/ns1/example-api/.", wantErr: true},
		{name: "trailing slash", uri: "ate-secret://k8s.io/default/ns1/example-api/token/", wantErr: true},
		{name: "extra leading slash", uri: "ate-secret://k8s.io//default/ns1/example-api/token", wantErr: true},
		{name: "userinfo", uri: "ate-secret://user@k8s.io/default/ns1/example-api/token", wantErr: true},
		{name: "too long", uri: "ate-secret://k8s.io/default/ns1/example-api/" + strings.Repeat("k", 1000), wantErr: true},
		{name: "key required", uri: "ate-secret://k8s.io/default/ns1/example-api", wantErr: true},
		{name: "wrong scheme", uri: "https://k8s.io/default/ns1/example-api/token", wantErr: true},
		{name: "wrong provider", uri: "ate-secret://vault.io/default/ns1/example-api/token", wantErr: true},
		{name: "missing locator", uri: "ate-secret://k8s.io/ns1/example-api/token", wantErr: true},
		{name: "remote form not yet supported", uri: "ate-secret://k8s.io/cluster/remote-east/ns1/example-api/token", wantErr: true},
		{name: "too few segments", uri: "ate-secret://k8s.io/default/ns1", wantErr: true},
		{name: "too many segments", uri: "ate-secret://k8s.io/default/ns1/example-api/token/extra", wantErr: true},
		{name: "query not allowed", uri: "ate-secret://k8s.io/default/ns1/example-api/token?cluster=remote", wantErr: true},
		{name: "fragment not allowed", uri: "ate-secret://k8s.io/default/ns1/example-api/token#x", wantErr: true},
		{name: "percent-encoded separator", uri: "ate-secret://k8s.io/default/ns1/example-api/tok%2Fen", wantErr: true},
		{name: "percent-encoding of any kind", uri: "ate-secret://k8s.io/default/ns1/example-api/tok%2Den", wantErr: true},
		{name: "space in path", uri: "ate-secret://k8s.io/default/ns1/example-api/tok en", wantErr: true},
		{name: "unparseable", uri: "://://", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseURI(tc.uri)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseURI(%q) = %+v, want error", tc.uri, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseURI(%q) unexpected error: %v", tc.uri, err)
			}
			if got != tc.want {
				t.Errorf("ParseURI(%q) = %+v, want %+v", tc.uri, got, tc.want)
			}
		})
	}
}

func TestNamespaceAuthorizer(t *testing.T) {
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{
		Policies: []atespaceNamespacePolicy{
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1", "shared"}},
			{Atespace: "team-b", AllowedNamespaces: []string{"ns2"}},
		},
	})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	tests := []struct {
		atespace, namespace string
		want                bool
	}{
		{"team-a", "ns1", true},
		{"team-a", "shared", true},
		{"team-a", "ns2", false}, // namespace not in team-a's list
		{"team-b", "ns2", true},  // team-b's own namespace
		{"team-c", "ns1", false}, // atespace absent -> default deny
		{"team-a", "", false},    // empty namespace
	}
	for _, tc := range tests {
		if got := authz.Allowed(tc.atespace, tc.namespace); got != tc.want {
			t.Errorf("Allowed(%q, %q) = %v, want %v", tc.atespace, tc.namespace, got, tc.want)
		}
	}

	// An empty file denies everything.
	empty, err := newNamespaceAuthorizer(namespacePolicyFile{})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer(empty): %v", err)
	}
	if empty.Allowed("team-a", "ns1") {
		t.Error("empty authorizer allowed team-a/ns1, want deny")
	}

	// A policy without an atespace is rejected.
	if _, err := newNamespaceAuthorizer(namespacePolicyFile{
		Policies: []atespaceNamespacePolicy{{AllowedNamespaces: []string{"ns1"}}},
	}); err == nil {
		t.Error("newNamespaceAuthorizer accepted a policy with no atespace, want error")
	}
}

func TestFetchSecretAuthorization(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
		Data:       map[string][]byte{"token": []byte("s3cr3t")},
	}
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{
		Policies: []atespaceNamespacePolicy{{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}}},
	})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	const teamAURI = "spiffe://substrate-actor.local/actor/team-a/my-actor"
	const teamBURI = "spiffe://substrate-actor.local/actor/team-b/my-actor"

	tests := []struct {
		name          string
		actorSpiffeID string
		uri           string
		wantCode      codes.Code
	}{
		{
			name:          "allowed",
			actorSpiffeID: teamAURI,
			uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
		},
		{
			name:          "namespace not permitted",
			actorSpiffeID: teamAURI,
			uri:           "ate-secret://k8s.io/default/ns2/example-api/token",
			wantCode:      codes.PermissionDenied,
		},
		{
			name:          "unknown atespace",
			actorSpiffeID: teamBURI,
			uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
			wantCode:      codes.PermissionDenied,
		},
		{
			name:          "garbage identity",
			actorSpiffeID: "not-a-spiffe-uri",
			uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
			wantCode:      codes.PermissionDenied,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(secret)
			srv := NewServer(client, authz, 0)
			resp, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{Uri: tc.uri, ActorSpiffeId: tc.actorSpiffeID})
			if tc.wantCode != codes.OK {
				if status.Code(err) != tc.wantCode {
					t.Fatalf("code = %v, want %v (err=%v)", status.Code(err), tc.wantCode, err)
				}
				// Each of these is refused before the Secret is read.
				if gets := countActions(client, "get", "secrets"); gets != 0 {
					t.Errorf("Secret Gets = %d, want 0 for a refused fetch", gets)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := string(resp.GetOpaqueBytes()); got != "s3cr3t" {
				t.Errorf("secret = %q, want s3cr3t", got)
			}
		})
	}
}

// allowAll is an authorizer that allows every fetch. Tests of the Secret read
// use it so they need no policy.
type allowAll struct{}

func (allowAll) mode() string { return "allow-all" }

func (allowAll) authorize(context.Context, string, SecretRef) error { return nil }

func (allowAll) authorizeSecret(context.Context, string, SecretRef, map[string]string) error {
	return nil
}

func (allowAll) describe(*statusContext) {}

func TestFetchSecret(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
		Data: map[string][]byte{
			"token": []byte("s3cr3t"),
		},
	}
	tests := []struct {
		name     string
		uri      string
		want     string
		wantCode codes.Code
	}{
		{
			name: "explicit key",
			uri:  "ate-secret://k8s.io/default/ns1/example-api/token",
			want: "s3cr3t",
		},
		{
			name:     "missing key",
			uri:      "ate-secret://k8s.io/default/ns1/example-api/nope",
			wantCode: codes.NotFound,
		},
		{
			name:     "secret not found",
			uri:      "ate-secret://k8s.io/default/ns1/absent/token",
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "remote form rejected",
			uri:      "ate-secret://k8s.io/cluster/remote-east/ns1/example-api/token",
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "bad uri",
			uri:      "ate-secret://vault.io/default/ns1/example-api",
			wantCode: codes.InvalidArgument,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(secret)
			srv := NewServer(client, allowAll{}, 0)
			resp, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
				Uri:           tc.uri,
				ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
			})
			if tc.wantCode != codes.OK {
				if status.Code(err) != tc.wantCode {
					t.Fatalf("FetchSecret(%q) code = %v, want %v (err=%v)", tc.uri, status.Code(err), tc.wantCode, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("FetchSecret(%q) unexpected error: %v", tc.uri, err)
			}
			if got := string(resp.GetOpaqueBytes()); got != tc.want {
				t.Errorf("FetchSecret(%q) = %q, want %q", tc.uri, got, tc.want)
			}
		})
	}
}

// Fetches of one Secret within the TTL share a single read, whichever key they
// ask for. Authorization still runs on a cached Secret, a failed read is not
// cached, and an expired entry is read again.
func TestFetchSecretCache(t *testing.T) {
	// team-a may read any Secret in ns1; team-b only labeled ones.
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
		{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}},
		{
			Atespace: "team-b", AllowedNamespaces: []string{"ns1"},
			SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/credential": "true"}},
		},
	}})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	const teamA = "spiffe://substrate-actor.local/actor/team-a/my-actor"
	const teamB = "spiffe://substrate-actor.local/actor/team-b/my-actor"

	type fetch struct {
		// wait is how long to sleep before this fetch, on synctest's clock.
		wait     time.Duration
		actor    string
		key      string
		wantCode codes.Code
	}
	tests := []struct {
		name string
		ttl  time.Duration
		// createAfter is how many fetches run before the Secret exists.
		createAfter int
		fetches     []fetch
		wantGets    int
	}{
		{
			name:     "keys share a read",
			ttl:      time.Hour,
			fetches:  []fetch{{actor: teamA, key: "token"}, {actor: teamA, key: "user"}},
			wantGets: 1,
		},
		{
			name:     "zero ttl reads every time",
			fetches:  []fetch{{actor: teamA, key: "token"}, {actor: teamA, key: "user"}},
			wantGets: 2,
		},
		{
			name:     "cached secret still checked against labels",
			ttl:      time.Hour,
			fetches:  []fetch{{actor: teamA, key: "token"}, {actor: teamB, key: "token", wantCode: codes.PermissionDenied}},
			wantGets: 1,
		},
		{
			name:        "missing secret not cached",
			ttl:         time.Hour,
			createAfter: 1,
			fetches:     []fetch{{actor: teamA, key: "token", wantCode: codes.PermissionDenied}, {actor: teamA, key: "token"}},
			wantGets:    2,
		},
		{
			name:     "expired entry read again",
			ttl:      10 * time.Second,
			fetches:  []fetch{{actor: teamA, key: "token"}, {wait: 10 * time.Second, actor: teamA, key: "token"}},
			wantGets: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := fake.NewSimpleClientset()
				srv := NewServer(client, authz, tc.ttl)
				for i, f := range tc.fetches {
					if i == tc.createAfter {
						if err := client.Tracker().Add(&corev1.Secret{
							ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
							Data:       map[string][]byte{"token": []byte("s3cr3t"), "user": []byte("bob")},
						}); err != nil {
							t.Fatalf("adding Secret: %v", err)
						}
					}
					time.Sleep(f.wait)
					_, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
						Uri:           "ate-secret://k8s.io/default/ns1/example-api/" + f.key,
						ActorSpiffeId: f.actor,
					})
					if status.Code(err) != f.wantCode {
						t.Fatalf("fetch %d: code = %v, want %v (err=%v)", i, status.Code(err), f.wantCode, err)
					}
				}
				if gets := countActions(client, "get", "secrets"); gets != tc.wantGets {
					t.Errorf("Secret Gets = %d, want %d", gets, tc.wantGets)
				}
			})
		})
	}
}

// gatedSecrets counts Secret Gets and holds each one until gate closes. The
// fake clientset runs reactors under a mutex, so a blocking reactor would
// serialize the callers instead.
type gatedSecrets struct {
	kubernetes.Interface
	gate chan struct{}
	gets atomic.Int32
}

func (g *gatedSecrets) CoreV1() typedcorev1.CoreV1Interface {
	return gatedCoreV1{g.Interface.CoreV1(), g}
}

type gatedCoreV1 struct {
	typedcorev1.CoreV1Interface
	g *gatedSecrets
}

func (c gatedCoreV1) Secrets(namespace string) typedcorev1.SecretInterface {
	return gatedSecretClient{c.CoreV1Interface.Secrets(namespace), c.g}
}

type gatedSecretClient struct {
	typedcorev1.SecretInterface
	g *gatedSecrets
}

func (s gatedSecretClient) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error) {
	s.g.gets.Add(1)
	<-s.g.gate
	return s.SecretInterface.Get(ctx, name, opts)
}

// Concurrent fetches of one Secret share a single read, even with the cache
// disabled.
func TestFetchSecretCollapsesConcurrentReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &gatedSecrets{
			Interface: fake.NewSimpleClientset(&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
				Data:       map[string][]byte{"token": []byte("s3cr3t")},
			}),
			gate: make(chan struct{}),
		}
		srv := NewServer(client, allowAll{}, 0)

		const callers = 8
		var wg sync.WaitGroup
		errs := make(chan error, callers)
		for range callers {
			wg.Go(func() {
				_, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
					Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
					ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
				})
				errs <- err
			})
		}
		// Every caller is now parked on the read or on the flight, so none
		// can arrive after the read completes and start its own.
		synctest.Wait()
		close(client.gate)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Errorf("FetchSecret: %v", err)
			}
		}
		if gets := client.gets.Load(); gets != 1 {
			t.Errorf("Secret Gets = %d, want 1 for %d concurrent callers", gets, callers)
		}
	})
}

// A grant narrowed by label admits only Secrets carrying those labels. A grant
// with no selector keeps admitting every Secret in the namespace, which is
// what every policy written before the field existed already means.
func TestFetchSecretSecretNarrowing(t *testing.T) {
	const actorURI = "spiffe://substrate-actor.local/actor/team-a/my-actor"
	model := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "model-key", Namespace: "ns1",
			Labels: map[string]string{"example.com/credential": "true"},
		},
		Data: map[string][]byte{"token": []byte("s3cr3t")},
	}
	caPool := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "actor-id-ca-pool", Namespace: "ns1"},
		Data:       map[string][]byte{"token": []byte("private")},
	}

	tests := []struct {
		name     string
		policy   atespaceNamespacePolicy
		secret   string
		wantCode codes.Code
	}{
		{
			name:   "no narrowing admits everything in the namespace",
			policy: atespaceNamespacePolicy{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}},
			secret: "actor-id-ca-pool",
		},
		{
			name: "label grant admits a labeled secret",
			policy: atespaceNamespacePolicy{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/credential": "true"}}},
			secret: "model-key",
		},
		{
			name: "label grant refuses an unlabeled secret",
			policy: atespaceNamespacePolicy{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/credential": "true"}}},
			secret:   "actor-id-ca-pool",
			wantCode: codes.PermissionDenied,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			authz, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{tc.policy}})
			if err != nil {
				t.Fatalf("newNamespaceAuthorizer: %v", err)
			}
			srv := NewServer(fake.NewSimpleClientset(model, caPool), authz, 0)
			resp, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
				Uri:           "ate-secret://k8s.io/default/ns1/" + tc.secret + "/token",
				ActorSpiffeId: actorURI,
			})
			if tc.wantCode != codes.OK {
				if status.Code(err) != tc.wantCode {
					t.Fatalf("code = %v, want %v (err=%v)", status.Code(err), tc.wantCode, err)
				}
				if resp.GetOpaqueBytes() != nil {
					t.Fatal("denied request returned secret bytes")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(resp.GetOpaqueBytes()) == 0 {
				t.Fatal("allowed request returned no bytes")
			}
		})
	}
}

// A malformed label can never match, so it would narrow a grant to nothing and
// read as the policy being ignored. Loading fails instead.
func TestNewNamespaceAuthorizerRejectsMalformedNarrowing(t *testing.T) {
	tests := []struct {
		name   string
		policy atespaceNamespacePolicy
	}{
		{"invalid label key", atespaceNamespacePolicy{Atespace: "team-a",
			AllowedNamespaces: []string{"ns1"}, SecretSelector: &secretSelector{MatchLabels: map[string]string{"not a key": "v"}}}},
		{"invalid label value", atespaceNamespacePolicy{Atespace: "team-a",
			AllowedNamespaces: []string{"ns1"}, SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/k": "not a value!"}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := newNamespaceAuthorizer(namespacePolicyFile{
				Policies: []atespaceNamespacePolicy{tc.policy},
			}); err == nil {
				t.Fatal("expected an error, got none")
			}
		})
	}
}

// The policy arrives as YAML, so the wire shape needs its own test: a struct
// literal cannot catch a wrong field tag, and an absent selector must mean no
// narrowing rather than a selector that matches nothing.
// The install applies the shipped namespace policy when none exists. The
// provider must start with it, and it must grant nothing until an operator
// lists atespaces.
func TestShippedNamespacePolicyGrantsNothing(t *testing.T) {
	raw, err := os.ReadFile("../../../manifests/egress-credential-injection/namespace-policy.yaml")
	if err != nil {
		t.Fatalf("reading the shipped policy: %v", err)
	}
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal(raw, &cm); err != nil {
		t.Fatalf("parsing the shipped policy ConfigMap: %v", err)
	}
	policy, ok := cm.Data["namespace-policy.yaml"]
	if !ok {
		t.Fatal("shipped policy ConfigMap has no namespace-policy.yaml key, the file the provider mounts")
	}
	path := t.TempDir() + "/policy.yaml"
	if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
		t.Fatalf("write policy: %v", err)
	}
	authz, err := LoadNamespaceAuthorizer(path)
	if err != nil {
		t.Fatalf("LoadNamespaceAuthorizer(shipped policy): %v", err)
	}
	if grants := authz.Grants(); len(grants) != 0 {
		t.Errorf("shipped policy grants %v, want nothing", grants)
	}
}

func TestLoadNamespaceAuthorizerSecretNarrowing(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/policy.yaml"
	if err := os.WriteFile(path, []byte(`policies:
- atespace: team-a
  allowedNamespaces: [ns1]
  secretSelector:
    matchLabels:
      example.com/credential: "true"
- atespace: team-b
  allowedNamespaces: [ns2]
`), 0o600); err != nil {
		t.Fatalf("write policy: %v", err)
	}
	authz, err := LoadNamespaceAuthorizer(path)
	if err != nil {
		t.Fatalf("LoadNamespaceAuthorizer: %v", err)
	}
	// team-a narrows by label, so only the Secret's labels can settle it.
	if authz.AllowedSecret("team-a", "ns1", nil) {
		t.Error("policy with a selector: got unconditionally allowed, want narrowed")
	}
	if !authz.AllowedSecret("team-a", "ns1", map[string]string{"example.com/credential": "true"}) {
		t.Error("labeled secret: got refused, want permitted")
	}
	if authz.AllowedSecret("team-a", "ns1", map[string]string{"other": "x"}) {
		t.Error("unlabeled secret: got permitted, want refused")
	}
	// team-b narrows by nothing, so the grant stays namespace-wide.
	if !authz.AllowedSecret("team-b", "ns2", nil) {
		t.Error("policy without narrowing: got narrowed, want unconditionally allowed")
	}
}

// A typo like matchLabel, or an unsupported field like matchExpressions, must
// fail to load rather than silently parse as an empty selector, which would
// grant every Secret in the namespace.
func TestLoadNamespaceAuthorizerRejectsUnknownFields(t *testing.T) {
	tests := []struct {
		name   string
		policy string
	}{
		{"misspelled field", `policies:
- atespace: team-a
  allowedNamespaces: [ns1]
  secretSelector:
    matchLabel:
      example.com/credential: "true"
`},
		{"unsupported field", `policies:
- atespace: team-a
  allowedNamespaces: [ns1]
  secretSelector:
    matchExpressions:
    - key: example.com/credential
      operator: Exists
`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := dir + "/policy.yaml"
			if err := os.WriteFile(path, []byte(tc.policy), 0o600); err != nil {
				t.Fatalf("write policy: %v", err)
			}
			if _, err := LoadNamespaceAuthorizer(path); err == nil {
				t.Fatal("expected an error, got none")
			}
		})
	}
}

// The provider rereads its policy when the file changes, and keeps the last
// good policy while the file fails to load.
func TestLoadNamespaceAuthorizerReloads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.yaml")
	dataLink := filepath.Join(dir, "..data")
	// path resolves through the ..data symlink, and each step swaps that
	// symlink to a new directory, the way the kubelet updates a ConfigMap
	// volume.
	if err := os.Symlink(filepath.Join("..data", "policy.yaml"), path); err != nil {
		t.Fatalf("link policy: %v", err)
	}
	version := 0
	replace := func(t *testing.T, content string) {
		t.Helper()
		version++
		target := fmt.Sprintf("..v%d", version)
		if err := os.Mkdir(filepath.Join(dir, target), 0o700); err != nil {
			t.Fatalf("create policy dir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, target, "policy.yaml"), []byte(content), 0o600); err != nil {
			t.Fatalf("write policy: %v", err)
		}
		tmp := filepath.Join(dir, "..data_tmp")
		if err := os.Symlink(target, tmp); err != nil {
			t.Fatalf("link policy dir: %v", err)
		}
		if err := os.Rename(tmp, dataLink); err != nil {
			t.Fatalf("swap policy dir: %v", err)
		}
	}
	replace(t, "policies:\n- atespace: team-a\n  allowedNamespaces: [ns1]\n")
	authz, err := LoadNamespaceAuthorizer(path)
	if err != nil {
		t.Fatalf("LoadNamespaceAuthorizer: %v", err)
	}

	steps := []struct {
		name string
		// content replaces the file; empty removes it.
		content     string
		wantAllowed []string
		wantRefused []string
		wantErr     bool
	}{
		{
			name:        "grant moves to another namespace",
			content:     "policies:\n- atespace: team-a\n  allowedNamespaces: [ns2]\n",
			wantAllowed: []string{"ns2"},
			wantRefused: []string{"ns1"},
		},
		{
			name:        "malformed file keeps the previous policy",
			content:     "policies:\n- atespace: team-a\n  allowedNamespace: [ns3]\n",
			wantAllowed: []string{"ns2"},
			wantRefused: []string{"ns3"},
			wantErr:     true,
		},
		{
			name:        "fixed file loads",
			content:     "policies:\n- atespace: team-a\n  allowedNamespaces: [ns3]\n",
			wantAllowed: []string{"ns3"},
			wantRefused: []string{"ns2"},
		},
		{
			name:        "missing file keeps the previous policy",
			wantAllowed: []string{"ns3"},
			wantErr:     true,
		},
		{
			name:        "file comes back",
			content:     "policies: []\n",
			wantRefused: []string{"ns3"},
		},
	}
	for _, step := range steps {
		if step.content == "" {
			if err := os.Remove(dataLink); err != nil {
				t.Fatalf("%s: remove policy: %v", step.name, err)
			}
		} else {
			replace(t, step.content)
		}
		for _, ns := range step.wantAllowed {
			if !authz.Allowed("team-a", ns) || !authz.AllowedSecret("team-a", ns, nil) {
				t.Errorf("%s: team-a/%s refused, want allowed", step.name, ns)
			}
		}
		for _, ns := range step.wantRefused {
			if authz.Allowed("team-a", ns) || authz.AllowedSecret("team-a", ns, nil) {
				t.Errorf("%s: team-a/%s allowed, want refused", step.name, ns)
			}
		}
		if err := authz.LoadError(); (err != nil) != step.wantErr {
			t.Errorf("%s: LoadError() = %v, want error %v", step.name, err, step.wantErr)
		}
	}
}

// Each policy is its own grant and they are OR-ed. Merging them into one would
// let a narrow policy take away what a broad one granted, and would AND the
// selectors of separate policies together.
func TestNamespaceAuthorizerPoliciesAreOred(t *testing.T) {
	t.Run("a narrow policy does not revoke a broad one", func(t *testing.T) {
		a, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}},
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/credential": "true"}}},
		}})
		if err != nil {
			t.Fatalf("newNamespaceAuthorizer: %v", err)
		}
		if got := a.AllowedSecret("team-a", "ns1", nil); !got {
			t.Error("got narrowed, want unconditionally allowed: the unrestricted policy still stands")
		}
	})

	t.Run("either selector admits, and each keeps its own keys", func(t *testing.T) {
		a, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"tier": "prod"}}},
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"team": "x"}}},
		}})
		if err != nil {
			t.Fatalf("newNamespaceAuthorizer: %v", err)
		}
		if !a.AllowedSecret("team-a", "ns1", map[string]string{"tier": "prod"}) {
			t.Error("a Secret matching the first policy was refused")
		}
		if !a.AllowedSecret("team-a", "ns1", map[string]string{"team": "x"}) {
			t.Error("a Secret matching the second policy was refused")
		}
		if a.AllowedSecret("team-a", "ns1", map[string]string{"other": "y"}) {
			t.Error("a Secret matching neither policy was admitted")
		}
	})

	t.Run("every label in one selector is required", func(t *testing.T) {
		a, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
			{Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
				SecretSelector: &secretSelector{MatchLabels: map[string]string{"tier": "prod", "team": "x"}}},
		}})
		if err != nil {
			t.Fatalf("newNamespaceAuthorizer: %v", err)
		}
		if a.AllowedSecret("team-a", "ns1", map[string]string{"tier": "prod"}) {
			t.Error("a Secret carrying only one of the two labels was admitted")
		}
		if !a.AllowedSecret("team-a", "ns1", map[string]string{"tier": "prod", "team": "x"}) {
			t.Error("a Secret carrying both labels was refused")
		}
	})
}

// A missing Secret and a refused one must get the same answer. Otherwise a
// caller could try names and learn which Secrets the namespace holds.
func TestFetchSecretHidesExistence(t *testing.T) {
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{{
		Atespace: "team-a", AllowedNamespaces: []string{"ns1"},
		SecretSelector: &secretSelector{MatchLabels: map[string]string{"example.com/credential": "true"}},
	}}})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	present := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "actor-id-ca-pool", Namespace: "ns1"},
		Data:       map[string][]byte{"token": []byte("private")},
	}
	tests := []struct {
		name string
		srv  *Server
	}{
		// The Secret exists but lacks the label the grant requires.
		{name: "label grant", srv: NewServer(fake.NewSimpleClientset(present), authz, 0)},
		// The review refuses the existing Secret and allows the missing one.
		{name: "access review", srv: rbacServer(reviewedClient(func(review *authorizationv1.LocalSubjectAccessReview) reviewAnswer {
			return reviewAnswer{allowed: review.Spec.ResourceAttributes.Name == "no-such-secret"}
		}, present), 0, 0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ask := func(name string) (codes.Code, string) {
				_, err := tc.srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
					Uri:           "ate-secret://k8s.io/default/ns1/" + name + "/token",
					ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
				})
				return status.Code(err), status.Convert(err).Message()
			}
			presentCode, presentMsg := ask("actor-id-ca-pool")
			absentCode, absentMsg := ask("no-such-secret")

			if presentCode != codes.PermissionDenied || absentCode != codes.PermissionDenied {
				t.Fatalf("codes = %v and %v, want both PermissionDenied", presentCode, absentCode)
			}
			// The message repeats the name the caller sent, which tells the
			// caller nothing new. The rest of the message must be the same.
			presentShape := strings.Replace(presentMsg, "actor-id-ca-pool", "<name>", 1)
			absentShape := strings.Replace(absentMsg, "no-such-secret", "<name>", 1)
			if presentShape != absentShape {
				t.Errorf("messages differ beyond the name, so existence leaks:\n  present: %s\n  absent : %s", presentMsg, absentMsg)
			}
		})
	}
}

// A missing Secret must look the same as one that fails the label check:
// PermissionDenied either way, even for a grant that is not narrowed by label.
func TestFetchSecretMissingSecretIsPermissionDenied(t *testing.T) {
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
		{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}},
	}})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	srv := NewServer(fake.NewSimpleClientset(), authz, 0)
	if _, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
		Uri:           "ate-secret://k8s.io/default/ns1/no-such-secret/token",
		ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
}

// The gateway only tells the actor that the request was denied. An operator
// needs the provider's log to see why a Secret could not be read.
func TestFetchSecretLogsWhyTheReadFailed(t *testing.T) {
	authz, err := newNamespaceAuthorizer(namespacePolicyFile{Policies: []atespaceNamespacePolicy{
		{Atespace: "team-a", AllowedNamespaces: []string{"ns1"}},
	}})
	if err != nil {
		t.Fatalf("newNamespaceAuthorizer: %v", err)
	}
	secrets := schema.GroupResource{Resource: "secrets"}
	tests := []struct {
		name string
		// getErr is the error the Secret read returns. With nil, the fake
		// reports that the Secret does not exist.
		getErr    error
		wantCode  codes.Code
		wantLevel slog.Level
		wantMsg   string
	}{
		{
			name:      "secret does not exist",
			wantCode:  codes.PermissionDenied,
			wantLevel: slog.LevelWarn,
			wantMsg:   "credential request denied: secret not found",
		},
		{
			name:      "provider may not read the secret",
			getErr:    k8serrors.NewForbidden(secrets, "example-api", errors.New("no RoleBinding for the provider")),
			wantCode:  codes.PermissionDenied,
			wantLevel: slog.LevelError,
			wantMsg:   "secret read forbidden: the provider may not read Secrets in this namespace",
		},
		{
			name:      "kubernetes api error",
			getErr:    k8serrors.NewServiceUnavailable("apiserver is shutting down"),
			wantCode:  codes.Unavailable,
			wantLevel: slog.LevelError,
			wantMsg:   "secret read failed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			orig := slog.Default()
			t.Cleanup(func() { slog.SetDefault(orig) })
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))

			client := fake.NewSimpleClientset()
			if tc.getErr != nil {
				client.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tc.getErr
				})
			}
			srv := NewServer(client, authz, 0)
			_, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
				Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
				ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
			})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("code = %v, want %v (err=%v)", status.Code(err), tc.wantCode, err)
			}

			var got []string
			for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
				var record struct {
					Level     string `json:"level"`
					Msg       string `json:"msg"`
					Namespace string `json:"namespace"`
					Secret    string `json:"secret"`
				}
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					t.Fatalf("log line %q is not JSON: %v", line, err)
				}
				got = append(got, record.Level+" "+record.Msg)
				if record.Msg == tc.wantMsg && record.Level == tc.wantLevel.String() && record.Namespace == "ns1" && record.Secret == "example-api" {
					return
				}
			}
			t.Errorf("no %s log %q for ns1/example-api; logged: %q", tc.wantLevel, tc.wantMsg, got)
		})
	}
}
