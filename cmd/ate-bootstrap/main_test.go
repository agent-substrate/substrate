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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"go.ate.dev/substrate/internal/apiconfig"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/localjwtauthority"
)

func baseConfig() config {
	return config{
		namespace:         "ate-system",
		podcertNamespace:  "podcertificate-controller-system",
		actorJWTAlgorithm: "ES256",
		apiAudience:       "api.ate-system.svc",
		sandboxConfigMode: "createIfMissing",
		crdTimeout:        time.Second,
		pollInterval:      10 * time.Millisecond,
	}
}

func newDynamic(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		sandboxConfigsGVR: "SandboxConfigList",
		crdGVR:            "CustomResourceDefinitionList",
	}, objects...)
}

func TestCreatesMissingKeyPoolsInTheFormatsOfTheControlPlane(t *testing.T) {
	ctx := context.Background()
	typed := fake.NewClientset()
	cfg := baseConfig()
	cfg.createKeyPools = true
	cfg.createPodcertCAs = true

	if err := run(ctx, cfg, typed, newDynamic()); err != nil {
		t.Fatalf("run() = %v", err)
	}

	for ns, names := range map[string][]string{
		cfg.podcertNamespace: {secretServiceDNSCA, secretPodIdentityCA, secretPostgresCA},
		cfg.namespace:        {secretActorIDCAPool, secretEgressMITMCAPool},
	} {
		for _, name := range names {
			secret, err := typed.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Secret %s/%s: %v", ns, name, err)
			}
			if secret.Type != corev1.SecretTypeTLS || len(secret.Data[corev1.TLSCertKey]) == 0 || len(secret.Data[corev1.TLSPrivateKeyKey]) == 0 {
				t.Errorf("Secret %s/%s: want a TLS Secret with the root and its key", ns, name)
			}
			pool, err := localca.Unmarshal(secret.Data["pool"])
			if err != nil || len(pool.CAs) != 1 || pool.ActiveForSigning != poolKeyID {
				t.Errorf("Secret %s/%s: want a pool with one active CA, got %v (%v)", ns, name, pool, err)
			}
		}
	}

	jwt, err := typed.CoreV1().Secrets(cfg.namespace).Get(ctx, secretActorIDJWTPool, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("JWT pool: %v", err)
	}
	if _, err := localjwtauthority.Unmarshal(jwt.Data["pool"]); err != nil {
		t.Errorf("JWT pool: %v", err)
	}

	certs, err := typed.CoreV1().Secrets(cfg.namespace).Get(ctx, secretActorIDCACerts, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("actor-id-ca-certs: %v", err)
	}
	if !strings.HasPrefix(string(certs.Data["ca.crt"]), "-----BEGIN CERTIFICATE-----") {
		t.Errorf("actor-id-ca-certs: want the PEM roots, got %q", certs.Data["ca.crt"])
	}
	if strings.Contains(string(certs.Data["ca.crt"]), "PRIVATE KEY") {
		t.Error("actor-id-ca-certs holds a private key")
	}
}

func TestKeepsExistingKeyPools(t *testing.T) {
	ctx := context.Background()
	existing := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: secretActorIDJWTPool},
		Data:       map[string][]byte{"pool": []byte("existing")},
	}
	typed := fake.NewClientset(existing)
	cfg := baseConfig()
	cfg.createKeyPools = true

	if err := run(ctx, cfg, typed, newDynamic()); err != nil {
		t.Fatalf("run() = %v", err)
	}
	got, err := typed.CoreV1().Secrets("ate-system").Get(ctx, secretActorIDJWTPool, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data["pool"]) != "existing" {
		t.Errorf("JWT pool = %q, want the existing pool kept", got.Data["pool"])
	}
}

func TestCreatesTheAuthConfigOnlyWhenMissing(t *testing.T) {
	ctx := context.Background()
	cfg := baseConfig()
	cfg.createAuthConfig = true
	cfg.serviceAccountIssuer = inClusterIssuer

	typed := fake.NewClientset()
	if err := run(ctx, cfg, typed, newDynamic()); err != nil {
		t.Fatalf("run() = %v", err)
	}
	cm, err := typed.CoreV1().ConfigMaps("ate-system").Get(ctx, configMapAPIAuthn, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	authn, err := apiconfig.ParseAuthenticationConfig([]byte(cm.Data["authentication.yaml"]))
	if err != nil {
		t.Fatalf("authentication.yaml: %v", err)
	}
	p := authn.JWTProviders[0]
	if p.Issuer != inClusterIssuer || p.Audiences[0] != "api.ate-system.svc" || p.DiscoveryTokenFile == "" {
		t.Errorf("provider = %+v, want the in-cluster issuer, the API audience and the discovery token", p)
	}

	kept := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: configMapAPIAuthn},
		Data:       map[string]string{"authentication.yaml": "operator"},
	}
	typed = fake.NewClientset(kept)
	if err := run(ctx, cfg, typed, newDynamic()); err != nil {
		t.Fatalf("run() = %v", err)
	}
	cm, _ = typed.CoreV1().ConfigMaps("ate-system").Get(ctx, configMapAPIAuthn, metav1.GetOptions{})
	if cm.Data["authentication.yaml"] != "operator" {
		t.Errorf("authentication.yaml = %q, want the operator's config kept", cm.Data["authentication.yaml"])
	}
}

func TestDiscoversTheIssuerAndRetriesOnTransientErrors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		wantIssuer string
		wantErr    bool
	}{
		{name: "published issuer", status: http.StatusOK, body: `{"issuer":"https://oidc.example.com/id/1"}`, wantIssuer: "https://oidc.example.com/id/1"},
		{name: "no discovery document", status: http.StatusNotFound, wantIssuer: inClusterIssuer},
		{name: "RBAC not propagated yet", status: http.StatusForbidden, wantErr: true},
		{name: "server error", status: http.StatusServiceUnavailable, wantErr: true},
		{name: "a proxy page instead of the document", status: http.StatusOK, body: `<html>sign in</html>`, wantErr: true},
		{name: "a document without an issuer", status: http.StatusOK, body: `{}`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/.well-known/openid-configuration" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			typed, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
			if err != nil {
				t.Fatal(err)
			}

			issuer, err := discoverIssuer(context.Background(), typed)
			if (err != nil) != tc.wantErr || issuer != tc.wantIssuer {
				t.Errorf("discoverIssuer() = %q, %v; want %q, error %t", issuer, err, tc.wantIssuer, tc.wantErr)
			}
		})
	}
}

func establishedCRD() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": "sandboxconfigs.ate.dev"},
		"status": map[string]any{"conditions": []any{
			map[string]any{"type": "Established", "status": "True"},
		}},
	}}
}

func sandboxConfig(version string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ate.dev/v1",
		"kind":       "SandboxConfig",
		"metadata":   map[string]any{"name": "gvisor-default"},
		"spec":       map[string]any{"sandboxClass": "gvisor", "defaultVersion": version},
	}}
}

func writeSandboxConfig(t *testing.T, version string) string {
	t.Helper()
	dir := t.TempDir()
	file := "# A comment, as the chart renders.\napiVersion: ate.dev/v1\nkind: SandboxConfig\nmetadata:\n  name: gvisor-default\nspec:\n  sandboxClass: gvisor\n  defaultVersion: " + version + "\n"
	if err := os.WriteFile(filepath.Join(dir, "gvisor-default.yaml"), []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func defaultVersion(t *testing.T, dyn *dynamicfake.FakeDynamicClient) string {
	t.Helper()
	got, err := dyn.Resource(sandboxConfigsGVR).Get(context.Background(), "gvisor-default", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("SandboxConfig: %v", err)
	}
	v, _, _ := unstructured.NestedString(got.Object, "spec", "defaultVersion")
	return v
}

func TestCreatesAMissingSandboxConfigAndKeepsAnEditedOne(t *testing.T) {
	ctx := context.Background()
	cfg := baseConfig()
	cfg.sandboxConfigsDir = writeSandboxConfig(t, "v8")

	dyn := newDynamic(establishedCRD())
	if err := run(ctx, cfg, fake.NewClientset(), dyn); err != nil {
		t.Fatalf("run() = %v", err)
	}
	if got := defaultVersion(t, dyn); got != "v8" {
		t.Errorf("defaultVersion = %q, want v8", got)
	}

	dyn = newDynamic(establishedCRD(), sandboxConfig("v7"))
	if err := run(ctx, cfg, fake.NewClientset(), dyn); err != nil {
		t.Fatalf("run() = %v", err)
	}
	if got := defaultVersion(t, dyn); got != "v7" {
		t.Errorf("defaultVersion = %q, want the operator's v7 kept", got)
	}
}

func TestFailsWhenTheSandboxConfigCRDNeverExists(t *testing.T) {
	cfg := baseConfig()
	cfg.sandboxConfigsDir = writeSandboxConfig(t, "v8")
	cfg.crdTimeout = 50 * time.Millisecond

	err := run(context.Background(), cfg, fake.NewClientset(), newDynamic())
	if err == nil || !strings.Contains(err.Error(), "sandboxconfigs.ate.dev") {
		t.Errorf("run() = %v, want a timeout that names the CRD", err)
	}
}

func TestValidate(t *testing.T) {
	for name, c := range map[string]config{
		"no namespace":         {sandboxConfigMode: "apply"},
		"podcert CAs, no ns":   {namespace: "a", createPodcertCAs: true, sandboxConfigMode: "apply"},
		"auth config, no aud":  {namespace: "a", createAuthConfig: true, sandboxConfigMode: "apply"},
		"unknown sandbox mode": {namespace: "a", sandboxConfigMode: "replace"},
	} {
		if err := c.validate(); err == nil {
			t.Errorf("%s: validate() = nil, want an error", name)
		}
	}
	if err := baseConfig().validate(); err != nil {
		t.Errorf("validate() = %v for a valid config", err)
	}
}
