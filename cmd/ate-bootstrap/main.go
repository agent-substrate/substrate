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

// Command ate-bootstrap is the bootstrap Job of the substrate Helm chart. It
// does the setup that a chart cannot render: it creates the missing key pools
// and the ate-api-server authentication config, and applies the default
// SandboxConfigs after their CRD exists. It never replaces an existing key
// pool, because a new key would invalidate every certificate and token issued
// from the old one.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/internal/apiconfig"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/localjwtauthority"
)

// The Secrets and the ConfigMap that the control plane reads. ate-setup
// creates the same objects.
const (
	secretActorIDJWTPool   = "actor-id-jwt-pool"
	secretActorIDCAPool    = "actor-id-ca-pool"
	secretActorIDCACerts   = "actor-id-ca-certs"
	secretEgressMITMCAPool = "egress-mitm-ca-pool"
	secretServiceDNSCA     = "service-dns-ca-pool"
	secretPodIdentityCA    = "pod-identity-ca-pool"
	secretPostgresCA       = "postgres-ca-pool"
	configMapAPIAuthn      = "ate-api-authentication"
)

const (
	// poolKeyID names the first CA of a new pool, as ate-setup does.
	poolKeyID = "1"
	// caValidity is how long a new root is valid, as with ate-setup.
	caValidity = 365 * 24 * time.Hour
	// inClusterIssuer is the issuer of a cluster that does not publish one.
	inClusterIssuer = "https://kubernetes.default.svc"
	fieldManager    = "ate-bootstrap"
)

var (
	sandboxConfigsGVR = schema.GroupVersionResource{Group: "ate.dev", Version: "v1", Resource: "sandboxconfigs"}
	crdGVR            = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
)

type config struct {
	namespace            string
	podcertNamespace     string
	createKeyPools       bool
	createPodcertCAs     bool
	actorJWTAlgorithm    string
	createAuthConfig     bool
	serviceAccountIssuer string
	apiAudience          string
	sandboxConfigsDir    string
	sandboxConfigMode    string
	crdTimeout           time.Duration
	pollInterval         time.Duration
}

func main() {
	var cfg config
	pflag.StringVar(&cfg.namespace, "namespace", "", "Namespace of the install, which holds the key pools and the authentication config (required)")
	pflag.StringVar(&cfg.podcertNamespace, "podcert-namespace", "", "Namespace of podcertificate-controller, which holds its CA pools")
	pflag.BoolVar(&cfg.createKeyPools, "create-key-pools", false, "Create the missing key pools in --namespace")
	pflag.BoolVar(&cfg.createPodcertCAs, "create-podcert-cas", false, "Create the missing CA pools in --podcert-namespace")
	pflag.StringVar(&cfg.actorJWTAlgorithm, "actor-jwt-algorithm", "ES256", "Signing algorithm of the key in a new actor JWT pool: ES256 or RS256")
	pflag.BoolVar(&cfg.createAuthConfig, "create-auth-config", false, "Create the ate-api-server authentication config when it does not exist")
	pflag.StringVar(&cfg.serviceAccountIssuer, "service-account-issuer", "", "Service account issuer that the authentication config trusts; empty reads it from the cluster's OpenID discovery document")
	pflag.StringVar(&cfg.apiAudience, "api-audience", "", "Audience of the service account tokens that ate-api-server accepts (required with --create-auth-config)")
	pflag.StringVar(&cfg.sandboxConfigsDir, "sandbox-configs-dir", "", "Directory of SandboxConfig YAML files to apply; empty applies none")
	pflag.StringVar(&cfg.sandboxConfigMode, "sandbox-config-mode", "createIfMissing", "createIfMissing keeps an existing SandboxConfig; apply updates it to the file")
	pflag.DurationVar(&cfg.crdTimeout, "crd-timeout", 5*time.Minute, "How long to wait for the SandboxConfig CRD")
	pflag.Parse()
	cfg.pollInterval = 2 * time.Second

	if err := cfg.validate(); err != nil {
		slog.Error("invalid flags", "error", err)
		os.Exit(2)
	}
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		slog.Error("loading the in-cluster config", "error", err)
		os.Exit(1)
	}
	typed, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		slog.Error("creating the Kubernetes client", "error", err)
		os.Exit(1)
	}
	dyn, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		slog.Error("creating the dynamic client", "error", err)
		os.Exit(1)
	}
	if err := run(context.Background(), cfg, typed, dyn); err != nil {
		slog.Error("bootstrap failed", "error", err)
		os.Exit(1)
	}
	slog.Info("bootstrap done")
}

func (c config) validate() error {
	if c.namespace == "" {
		return errors.New("--namespace is required")
	}
	if c.createPodcertCAs && c.podcertNamespace == "" {
		return errors.New("--podcert-namespace is required with --create-podcert-cas")
	}
	if c.createAuthConfig && c.apiAudience == "" {
		return errors.New("--api-audience is required with --create-auth-config")
	}
	if c.sandboxConfigMode != "createIfMissing" && c.sandboxConfigMode != "apply" {
		return fmt.Errorf("--sandbox-config-mode must be createIfMissing or apply, got %q", c.sandboxConfigMode)
	}
	return nil
}

func run(ctx context.Context, cfg config, typed kubernetes.Interface, dyn dynamic.Interface) error {
	if cfg.createPodcertCAs {
		for _, name := range []string{secretServiceDNSCA, secretPodIdentityCA, secretPostgresCA} {
			if err := ensureCAPool(ctx, typed, cfg.podcertNamespace, name, localca.KeyTypeED25519); err != nil {
				return err
			}
		}
	}
	if cfg.createKeyPools {
		if err := ensureJWTPool(ctx, typed, cfg.namespace, cfg.actorJWTAlgorithm); err != nil {
			return err
		}
		// External relying parties trust the actor identity root, so it uses
		// ECDSA P-256, which they accept more widely than Ed25519.
		for _, name := range []string{secretActorIDCAPool, secretEgressMITMCAPool} {
			if err := ensureCAPool(ctx, typed, cfg.namespace, name, localca.KeyTypeECDSAP256); err != nil {
				return err
			}
		}
		if err := ensureActorIDCACerts(ctx, typed, cfg.namespace); err != nil {
			return err
		}
	}
	if cfg.createAuthConfig {
		if err := ensureAuthConfig(ctx, typed, cfg); err != nil {
			return err
		}
	}
	if cfg.sandboxConfigsDir != "" {
		if err := applySandboxConfigs(ctx, dyn, cfg); err != nil {
			return err
		}
	}
	return nil
}

func secretExists(ctx context.Context, typed kubernetes.Interface, namespace, name string) (bool, error) {
	_, err := typed.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		return true, nil
	case apierrors.IsNotFound(err):
		return false, nil
	default:
		return false, fmt.Errorf("while reading Secret %s/%s: %w", namespace, name, err)
	}
}

// createSecret creates a Secret. Another run that created it first wins, so
// that two runs never replace each other's keys.
func createSecret(ctx context.Context, typed kubernetes.Interface, secret *corev1.Secret) error {
	_, err := typed.CoreV1().Secrets(secret.Namespace).Create(ctx, secret, metav1.CreateOptions{})
	switch {
	case err == nil:
		slog.Info("created Secret", "namespace", secret.Namespace, "name", secret.Name)
		return nil
	case apierrors.IsAlreadyExists(err):
		slog.Info("Secret exists; keeping it", "namespace", secret.Namespace, "name", secret.Name)
		return nil
	default:
		return fmt.Errorf("while creating Secret %s/%s: %w", secret.Namespace, secret.Name, err)
	}
}

// ensureCAPool creates a CA pool Secret in the format of kubectl-ate admin
// make-ca-pool: the pool, and the root and its key under the TLS keys, which
// the egress gateway mounts.
func ensureCAPool(ctx context.Context, typed kubernetes.Interface, namespace, name string, keyType localca.KeyType) error {
	exists, err := secretExists(ctx, typed, namespace, name)
	if err != nil || exists {
		if exists {
			slog.Info("CA pool exists; keeping it", "namespace", namespace, "name", name)
		}
		return err
	}
	ca, err := localca.GenerateCA(poolKeyID, keyType, caValidity)
	if err != nil {
		return fmt.Errorf("while generating the CA of %s/%s: %w", namespace, name, err)
	}
	pool, err := localca.Marshal(&localca.ConcretePool{CAs: []*localca.CA{ca}, ActiveForSigning: poolKeyID})
	if err != nil {
		return fmt.Errorf("while marshaling the CA pool of %s/%s: %w", namespace, name, err)
	}
	chain, err := ca.TLSCertificateChainPEM()
	if err != nil {
		return fmt.Errorf("while encoding the root of %s/%s: %w", namespace, name, err)
	}
	key, err := ca.TLSPrivateKeyPEM()
	if err != nil {
		return fmt.Errorf("while encoding the key of %s/%s: %w", namespace, name, err)
	}
	return createSecret(ctx, typed, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{"pool": pool, corev1.TLSCertKey: chain, corev1.TLSPrivateKeyKey: key},
	})
}

func ensureJWTPool(ctx context.Context, typed kubernetes.Interface, namespace, algorithm string) error {
	exists, err := secretExists(ctx, typed, namespace, secretActorIDJWTPool)
	if err != nil || exists {
		if exists {
			slog.Info("JWT pool exists; keeping it", "namespace", namespace, "name", secretActorIDJWTPool)
		}
		return err
	}
	pool, _, err := localjwtauthority.GeneratePool(algorithm, "")
	if err != nil {
		return fmt.Errorf("while generating the JWT pool: %w", err)
	}
	return createSecret(ctx, typed, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: secretActorIDJWTPool},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"pool": pool},
	})
}

// ensureActorIDCACerts publishes the roots of the actor identity CA pool
// without its signing key, for the egress gateway.
func ensureActorIDCACerts(ctx context.Context, typed kubernetes.Interface, namespace string) error {
	exists, err := secretExists(ctx, typed, namespace, secretActorIDCACerts)
	if err != nil || exists {
		return err
	}
	secret, err := typed.CoreV1().Secrets(namespace).Get(ctx, secretActorIDCAPool, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("while reading Secret %s/%s: %w", namespace, secretActorIDCAPool, err)
	}
	pool, err := localca.Unmarshal(secret.Data["pool"])
	if err != nil {
		return fmt.Errorf("while decoding the CA pool %s/%s: %w", namespace, secretActorIDCAPool, err)
	}
	var roots bytes.Buffer
	for _, ca := range pool.CAs {
		if ca.RootCertificate == nil {
			return fmt.Errorf("CA %q of %s/%s has no root certificate", ca.ID, namespace, secretActorIDCAPool)
		}
		if err := pem.Encode(&roots, &pem.Block{Type: "CERTIFICATE", Bytes: ca.RootCertificate.Raw}); err != nil {
			return fmt.Errorf("while encoding the roots of %s/%s: %w", namespace, secretActorIDCAPool, err)
		}
	}
	if roots.Len() == 0 {
		return fmt.Errorf("CA pool %s/%s has no CAs", namespace, secretActorIDCAPool)
	}
	return createSecret(ctx, typed, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: secretActorIDCACerts},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"ca.crt": roots.Bytes()},
	})
}

// ensureAuthConfig creates the authentication config of ate-api-server, which
// trusts the service account tokens of the cluster. An existing config is
// kept, because an operator may have added providers to it.
func ensureAuthConfig(ctx context.Context, typed kubernetes.Interface, cfg config) error {
	cms := typed.CoreV1().ConfigMaps(cfg.namespace)
	if _, err := cms.Get(ctx, configMapAPIAuthn, metav1.GetOptions{}); err == nil {
		slog.Info("authentication config exists; keeping it", "namespace", cfg.namespace, "name", configMapAPIAuthn)
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("while reading ConfigMap %s/%s: %w", cfg.namespace, configMapAPIAuthn, err)
	}
	issuer := cfg.serviceAccountIssuer
	if issuer == "" {
		var err error
		if issuer, err = discoverIssuer(ctx, typed); err != nil {
			return err
		}
	}
	provider := apiconfig.JWTProviderConfig{Name: "kubernetes", Issuer: issuer, Audiences: []string{cfg.apiAudience}}
	// An in-cluster issuer has no public discovery, so ate-api-server uses its
	// own service account CA and token for the OpenID discovery.
	if issuer == inClusterIssuer || issuer == inClusterIssuer+".cluster.local" {
		provider.CertificateAuthorityFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
		provider.DiscoveryTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	}
	authn := &apiconfig.AuthenticationConfig{JWTProviders: []apiconfig.JWTProviderConfig{provider}}
	if err := apiconfig.ValidateAuthenticationConfig(authn); err != nil {
		return fmt.Errorf("while validating the authentication config: %w", err)
	}
	data, err := yaml.Marshal(authn)
	if err != nil {
		return fmt.Errorf("while marshaling the authentication config: %w", err)
	}
	_, err = cms.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: cfg.namespace, Name: configMapAPIAuthn},
		Data:       map[string]string{"authentication.yaml": string(data)},
	}, metav1.CreateOptions{})
	switch {
	case err == nil:
		slog.Info("created the authentication config", "namespace", cfg.namespace, "issuer", issuer)
		return nil
	case apierrors.IsAlreadyExists(err):
		return nil
	default:
		return fmt.Errorf("while creating ConfigMap %s/%s: %w", cfg.namespace, configMapAPIAuthn, err)
	}
}

// discoverIssuer reads the issuer from the cluster's OpenID discovery
// document, which the system:service-account-issuer-discovery ClusterRole lets
// service accounts read. A cluster that serves no such document (404) uses the
// in-cluster issuer. Any other error is returned, so that the Job retries
// instead of writing a wrong issuer into a ConfigMap it never replaces.
func discoverIssuer(ctx context.Context, typed kubernetes.Interface) (string, error) {
	client := typed.Discovery().RESTClient()
	if client == nil {
		return inClusterIssuer, nil
	}
	raw, err := client.Get().AbsPath("/.well-known/openid-configuration").DoRaw(ctx)
	if apierrors.IsNotFound(err) {
		slog.Info("the cluster serves no OpenID discovery document; using the in-cluster issuer")
		return inClusterIssuer, nil
	}
	if err != nil {
		return "", fmt.Errorf("while reading the OpenID discovery document: %w", err)
	}
	var doc struct {
		Issuer string `json:"issuer"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("while parsing the OpenID discovery document: %w", err)
	}
	if doc.Issuer == "" {
		return "", errors.New("the OpenID discovery document has no issuer")
	}
	return doc.Issuer, nil
}

// applySandboxConfigs applies each SandboxConfig file in the directory, in
// name order, after the SandboxConfig CRD is established.
func applySandboxConfigs(ctx context.Context, dyn dynamic.Interface, cfg config) error {
	files, err := filepath.Glob(filepath.Join(cfg.sandboxConfigsDir, "*.yaml"))
	if err != nil {
		return err
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil
	}
	if err := waitForCRD(ctx, dyn, "sandboxconfigs.ate.dev", cfg.crdTimeout, cfg.pollInterval); err != nil {
		return err
	}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		obj := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(raw, &obj.Object); err != nil {
			return fmt.Errorf("while parsing %s: %w", file, err)
		}
		if err := applySandboxConfig(ctx, dyn, obj, cfg.sandboxConfigMode); err != nil {
			return err
		}
	}
	return nil
}

func applySandboxConfig(ctx context.Context, dyn dynamic.Interface, obj *unstructured.Unstructured, mode string) error {
	client := dyn.Resource(sandboxConfigsGVR)
	name := obj.GetName()
	if mode == "apply" {
		data, err := json.Marshal(obj.Object)
		if err != nil {
			return err
		}
		force := true
		if _, err := client.Patch(ctx, name, types.ApplyPatchType, data, metav1.PatchOptions{FieldManager: fieldManager, Force: &force}); err != nil {
			return fmt.Errorf("while applying SandboxConfig %s: %w", name, err)
		}
		slog.Info("applied SandboxConfig", "name", name)
		return nil
	}
	_, err := client.Create(ctx, obj, metav1.CreateOptions{FieldManager: fieldManager})
	switch {
	case err == nil:
		slog.Info("created SandboxConfig", "name", name)
		return nil
	case apierrors.IsAlreadyExists(err):
		slog.Info("SandboxConfig exists; keeping it", "name", name)
		return nil
	default:
		return fmt.Errorf("while creating SandboxConfig %s: %w", name, err)
	}
}

// waitForCRD waits until the CRD is established, so that the API server
// serves its resource.
func waitForCRD(ctx context.Context, dyn dynamic.Interface, name string, timeout, interval time.Duration) error {
	err := wait.PollUntilContextTimeout(ctx, interval, timeout, true, func(ctx context.Context) (bool, error) {
		crd, err := dyn.Resource(crdGVR).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		conditions, _, _ := unstructured.NestedSlice(crd.Object, "status", "conditions")
		for _, c := range conditions {
			if m, ok := c.(map[string]any); ok && m["type"] == "Established" && m["status"] == "True" {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("while waiting for CRD %s: %w", name, err)
	}
	return nil
}
