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

package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"go.ate.dev/substrate/internal/installdefaults"
)

// ValueKind is the type of a setting's value.
type ValueKind int

const (
	KindString ValueKind = iota
	KindBool
	KindInt
	KindDuration
	// KindPathList is a list of paths, held as one string joined by
	// os.PathListSeparator, as the environment variable is. The flag is
	// repeated once per path and the file takes a YAML sequence.
	KindPathList
)

// Setting declares one configurable value. It is the single definition: the
// flag set, the environment reader and the file schema are all projections of
// Registry, so a setting cannot reach one channel and miss another.
type Setting struct {
	// Key is the canonical name and the path in the configuration file,
	// dot-separated: "ateapi.postgres.connectionString".
	Key string
	// Env is the environment variable that supplies this setting.
	Env string
	// Flag is the command-line name, without the leading dashes.
	Flag string
	// Kind is the value type. Resolve parses raw strings against it.
	Kind ValueKind
	// Default applies when no channel supplies a value.
	Default string
	// Secret suppresses the value wherever configuration is displayed.
	Secret bool
	// Usage is the flag help text.
	Usage string
	// Commands restricts the flag to those command paths, named as they are
	// typed: "deploy benchmarks". Empty means a persistent flag on the root.
	//
	// Only the flag channel is scoped. The environment and the file reach
	// every setting, because a configuration document describes a whole
	// install and must parse the same way whichever subcommand reads it.
	Commands []string
}

// Registry is the settings the installer itself owns. Each entry is the one
// place a setting is declared: the flag, the environment variable and the
// file key are all projections of it.
//
// Settings that belong to one command are added by RegisterCommand instead;
// All returns both.
var Registry = []Setting{
	{
		// Key is kindCluster.enabled, not kind: a top-level "kind" would collide
		// with the document's own kind header field.
		Key: "kindCluster.enabled", Env: "ATE_INSTALL_KIND", Flag: "kind", Kind: KindBool, Default: "false",
		Usage: "Target a local Kind cluster: kind overlays, the local registry, and host-architecture builds",
	},
	{
		Key: "kindCluster.name", Env: "KIND_CLUSTER_NAME", Flag: "kind-cluster-name", Kind: KindString, Default: "kind",
		Usage: "Name of the Kind cluster to target",
	},
	{
		Key: "namespace", Env: "ATE_NAMESPACE", Flag: "namespace", Kind: KindString,
		Default: installdefaults.SystemNamespace,
		Usage:   "Namespace the control plane is installed into",
	},
	{
		Key: "kubeconfig", Env: "KUBECONFIG", Flag: "kubeconfig", Kind: KindString,
		Usage: "Path to the kubeconfig file",
	},
	{
		Key: "context", Env: "KUBECTL_CONTEXT", Flag: "context", Kind: KindString,
		Usage: "Name of the kubeconfig context to use",
	},

	{
		Key: "gcp.projectID", Env: "PROJECT_ID", Flag: "gcp-project-id", Kind: KindString,
		Usage: "GCP project holding the target cluster",
	},
	{
		Key: "gcp.clusterName", Env: "CLUSTER_NAME", Flag: "gcp-cluster-name", Kind: KindString,
		Usage: "GKE cluster name, used to fetch credentials and derive the JWT issuer",
	},
	{
		Key: "gcp.clusterLocation", Env: "CLUSTER_LOCATION", Flag: "gcp-cluster-location", Kind: KindString,
		Usage: "GKE cluster location",
	},

	{
		Key: "ko.dockerRepo", Env: "KO_DOCKER_REPO", Flag: "ko-docker-repo", Kind: KindString,
		Usage: "Registry ko pushes built images to",
	},
	{
		Key: "ko.defaultPlatforms", Env: "KO_DEFAULTPLATFORMS", Flag: "ko-default-platforms", Kind: KindString,
		Usage: "Platforms ko builds for",
	},
	{
		Key: "actorJWT.algorithm", Env: "ACTOR_JWT_ALGORITHM", Flag: "actor-jwt-algorithm",
		Kind: KindString, Default: "ES256",
		Usage: "Signing algorithm of the key in a new actor JWT pool: ES256 or RS256",
	},
	{
		// The default depends on the namespace, so buildConfig applies it.
		Key: "actorJWT.issuer", Env: "ACTOR_JWT_ISSUER", Flag: "actor-jwt-issuer", Kind: KindString,
		Usage: "iss claim of actor JWTs, as https://<host> with no path. Relying parties fetch " +
			"<issuer>/.well-known/openid-configuration (default https://idp.<namespace>.svc)",
	},
	{
		// Whitespace-separated, as the environment variable is. The value is
		// carried as written and split where it is used.
		Key: "docker.buildFlags", Env: "DOCKER_BUILD_FLAGS", Flag: "docker-build-flags",
		Kind:  KindString,
		Usage: "Extra docker buildx build flags for the images ko cannot build, whitespace-separated",
	},
	{
		Key: "images.repo", Env: "ATE_IMAGE_REPO", Flag: "image-repo", Kind: KindString,
		Usage: "Install pre-built images from this registry path instead of building from source",
	},
	{
		Key: "images.tag", Env: "ATE_IMAGE_TAG", Flag: "image-tag", Kind: KindString,
		Usage: "Tag the pre-built images carry (required with --image-repo)",
	},

	{
		Key: "storage.backend", Env: "STORAGE_BACKEND", Flag: "storage-backend", Kind: KindString,
		Default: StorageBackendGCS,
		Usage: "Object store of the objectstore-plugin sidecars: gcs, s3 (kind only, where it is the default) " +
			"or external, where a --component configures the sidecars",
	},
	{
		Key: "storage.bucketName", Env: "BUCKET_NAME", Flag: "storage-bucket-name", Kind: KindString,
		Usage: "Object-storage bucket passed to install scripts; the kind profile derives --snapshot-location from it",
	},
	{
		Key: "storage.snapshotLocation", Env: "SNAPSHOT_LOCATION", Flag: "snapshot-location", Kind: KindString,
		Usage: "Cluster-wide object-storage URI ate-api-server stores snapshots under, for example gs://BUCKET/PREFIX/ (required if the PerTemplateSnapshotLocation preview gate is not enabled)",
	},
	{
		Key: "storage.microVMAssetLocation", Env: "MICROVM_ASSET_LOCATION", Flag: "microvm-asset-location", Kind: KindString,
		Usage: "Object-storage `URI`, such as scheme://BUCKET/PREFIX, the microvm SandboxConfig fetches guest assets under " +
			"with --storage-backend=external. Upload the assets there first; ate-setup stages them only on gcs and s3",
	},
	{
		Key: "storage.transferGSAName", Env: "SNAPSHOT_TRANSFER_GSA_NAME", Flag: "snapshot-transfer-gsa-name", Kind: KindString,
		Usage: "Name of the Google service account snapshot transfers run as on GCS, in gcp.projectID. ate-api-server's credential exchange impersonates it (required to deploy ate-api-server on GKE, unused on kind)",
	},

	{
		Key: "components", Env: "ATE_INSTALL_COMPONENTS", Flag: "component", Kind: KindPathList,
		Usage: "Compose the kustomize component in `DIR` into every control plane apply, after " +
			"the installer's own components. Its patches must select their targets with target:. " +
			"Repeat to add more; they apply in order. Pass the same components to every later deploy",
	},

	{
		Key: "atenet.dataplane", Env: "ATE_ATENET_DATAPLANE", Flag: "atenet-dataplane", Kind: KindString,
		Default: RouterEnvoy,
		Usage:   "Atenet ingress and egress dataplane: envoy or agentgateway",
	},
	{
		Key: "atenet.egress.additionalExtprocService", Env: "ATE_ADDITIONAL_EGRESS_EXTPROC_SERVICE",
		Flag: "experimental-additional-egress-extproc-service", Kind: KindString,
		Usage: "Run an additional ext_proc authorization filter served by NS/SVC:PORT " +
			"(requires --atenet-dataplane=envoy)",
	},
	{
		Key: "atenet.egress.pepCacheTTL", Env: "ATE_EGRESS_PEP_CACHE_TTL",
		Flag: "egress-pep-cache-ttl", Kind: KindDuration, Default: DefaultEgressPEPCacheTTL.String(),
		Usage: "Local policy cache TTL for Envoy's egress PEP filter in whole seconds; 0s disables local caching",
	},
	{
		Key: "atenet.router.skip", Env: "ATE_INSTALL_NO_ATENET_ROUTER", Flag: "no-atenet-router",
		Kind: KindBool, Default: "false",
		Usage: "Do not install atenet-router, and delete one that ate-setup installed",
	},
	{
		Key: "atenet.egress.skip", Env: "ATE_INSTALL_NO_ATENET_EGRESS", Flag: "no-atenet-egress",
		Kind: KindBool, Default: "false",
		Usage: "Do not install atenet-egress and the bundled credential provider, " +
			"and delete those that ate-setup installed",
	},
	{
		Key: "atenet.egress.upstreamCABundleConfigMap", Env: "ATE_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP",
		Flag: "egress-upstream-ca-bundle-configmap", Kind: KindString,
		Usage: "ConfigMap in ate-system, as NAME or NAME/KEY, whose key (default " + defaultEgressUpstreamCABundleKey +
			") replaces the roots atenet-egress trusts for HTTPS origins",
	},

	{
		// No default: an unset level keeps the one an existing install has,
		// and a new install gets ate-setup's default.
		Key: "ateapi.logLevel", Env: "ATE_API_LOG_LEVEL", Flag: "ateapi-log-level", Kind: KindString,
		Usage: "ate-api-server log level: debug, info, warn, or error (default: keep the installed level, else info)",
	},
	{
		Key: "ateapi.expectedJWTIssuer", Env: "EXPECTED_JWT_ISSUER", Flag: "ateapi-expected-jwt-issuer",
		Kind:  KindString,
		Usage: "Service account token issuer ate-api-server trusts, overriding derivation and discovery",
	},
	{
		Key: "ateapi.authz.bootstrapOwners", Env: "ATE_API_AUTHZ_BOOTSTRAP_OWNERS",
		Flag: "ateapi-authz-bootstrap-owners", Kind: KindString,
		Usage: "Comma-separated principals that always hold owner on global:root. " +
			"Unset means kubectl-ate's ServiceAccount, system:serviceaccount:<namespace>:ate-client",
	},
	{
		Key: "ateapi.authz.egressGatewayExtraSPIFFEIDs", Env: "ATE_EGRESS_GATEWAY_EXTRA_SPIFFE_IDS",
		Flag: "egress-gateway-extra-spiffe-ids", Kind: KindString,
		Usage: "Comma-separated SPIFFE IDs that hold ate-api-server's egress_gateway role next to atenet-egress, " +
			"such as a credential provider that mints actor JWTs. The role also reads actors and mints actor " +
			"certificates. The podidentity signer issues spiffe://cluster.local/ns/<namespace>/sa/<service-account>",
	},
	{
		Key: "ateapi.defaultEgressGatewayAddress", Env: "ATE_DEFAULT_EGRESS_GATEWAY_ADDRESS",
		Flag: "default-egress-gateway-address", Kind: KindString,
		Default: atenetEgressAddress,
		Usage:   "Address (host:port) of the egress gateway that each actor's atunnel dials; none by default with --no-atenet-egress",
	},
	{
		// The egress gateway's credential providers: one JSON object, or a JSON array
		// of them for several. A repeated flag would be ideal, but a Setting holds one
		// string on every channel, so an array is the least worst option.
		Key: "atenet.egress.credentialProvider", Env: "ATE_CREDENTIAL_PROVIDER",
		Flag: "credential-provider", Kind: KindString,
		Usage: "Credential provider the egress gateway injects credentials from, as JSON; " +
			"required by deploy ate-system and deploy atenet, except with --no-atenet-egress. " + credentialProviderUsage +
			". A provider requires --atenet-dataplane=envoy",
	},
	{
		// Both pools use the read-write connection when only it is set; both
		// empty selects the bundled PostgreSQL.
		Key: "ateapi.postgres.readWrite.connectionString", Env: "ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING",
		Kind: KindString, Secret: true,
		Usage: "PostgreSQL connection string ate-api-server uses for normal application access",
	},
	{
		Key: "ateapi.postgres.owner.connectionString", Env: "ATE_API_POSTGRES_OWNER_CONNECTION_STRING",
		Kind: KindString, Secret: true,
		Usage: "PostgreSQL connection string ate-api-server uses for schema changes, " +
			"defaulting to the read-write one",
	},
	{
		Key: "ateapi.postgres.readWrite.role", Env: "ATE_API_POSTGRES_READ_WRITE_ROLE",
		Flag: "ateapi-postgres-read-write-role", Kind: KindString,
		Default: DefaultPostgresReadWriteRole,
		Usage:   "PostgreSQL role owning normal application access",
	},
	{
		Key: "ateapi.postgres.owner.role", Env: "ATE_API_POSTGRES_OWNER_ROLE",
		Flag: "ateapi-postgres-owner-role", Kind: KindString,
		Default: DefaultPostgresOwnerRole,
		Usage:   "PostgreSQL role owning the schema",
	},
	{
		Key: "ateapi.postgres.schema", Env: "ATE_API_POSTGRES_SCHEMA", Flag: "ateapi-postgres-schema",
		Kind:  KindString,
		Usage: "PostgreSQL schema holding the Substrate tables",
	},
	{
		Key: "ateapi.postgres.poolMaxConns", Env: "ATE_API_POSTGRES_POOL_MAX_CONNS",
		Flag: "ateapi-postgres-pool-max-conns", Kind: KindString,
		Usage: "Maximum connections in the apiserver's pgxpool",
	},
	{
		Key: "ateapi.postgres.serverCAFile", Env: "ATE_API_POSTGRES_SERVER_CA_FILE",
		Flag: "ateapi-postgres-server-ca-file", Kind: KindString,
		Usage: "Local PEM file holding an external PostgreSQL server CA",
	},
	{
		Key: "ateapi.postgres.storageClass", Env: "ATE_API_POSTGRES_STORAGE_CLASS",
		Flag: "ateapi-postgres-storage-class", Kind: KindString,
		Usage: "StorageClass for the bundled PostgreSQL volume, instead of the cluster default. " +
			"An existing install must delete the postgres StatefulSet and its claim first",
	},
	{
		Key: "ateapi.postgres.cloudsql.instance", Env: "ATE_API_POSTGRES_CLOUDSQL_INSTANCE",
		Flag: "ateapi-postgres-cloudsql-instance", Kind: KindString,
		Usage: "Cloud SQL instance connection name, PROJECT:REGION:INSTANCE",
	},
	{
		Key: "ateapi.postgres.cloudsql.gsa", Env: "ATE_API_POSTGRES_CLOUDSQL_GSA",
		Flag: "ateapi-postgres-cloudsql-gsa", Kind: KindString,
		Usage: "Google service account the Cloud SQL Auth Proxy authenticates as",
	},
	{
		Key: "ateapi.postgres.cloudsql.iamAuth", Env: "ATE_API_POSTGRES_CLOUDSQL_IAM_AUTH",
		Flag: "ateapi-postgres-cloudsql-iam-auth", Kind: KindString,
		Usage: "Enable automatic IAM database authentication: true or false",
	},
	{
		Key: "ateapi.postgres.cloudsql.ipType", Env: "ATE_API_POSTGRES_CLOUDSQL_IP_TYPE",
		Flag: "ateapi-postgres-cloudsql-ip-type", Kind: KindString,
		Usage: "Instance address the Cloud SQL proxy dials: private, public or psc",
	},

	{
		Key: "podcert.workersPerSigner", Env: "ATE_INSTALL_PODCERT_WORKERS_PER_SIGNER",
		Flag: "podcert-workers-per-signer", Kind: KindInt, Default: "0",
		Usage: "Worker goroutines per signer in podcertificate-controller",
	},
	{
		Key: "e2e.tuning", Env: "ATE_INSTALL_E2E_TUNING", Flag: "e2e-tuning",
		Kind: KindBool, Default: "false",
		Usage: "Apply the e2e test component (short atelet snapshot delays for end-to-end test runs)",
	},
	{
		Key: "e2e.envoyConcurrency", Env: "E2E_ATE_ENVOY_CONCURRENCY",
		Flag: "e2e-envoy-concurrency", Kind: KindInt, Default: "0",
		Usage: "Worker threads (--concurrency) for the Envoy container in atenet-egress",
	},

	{
		Key: "rolloutTimeout", Env: "ATE_INSTALL_ROLLOUT_TIMEOUT", Flag: "rollout-timeout",
		Kind: KindDuration, Default: DefaultRolloutTimeout.String(),
		Usage: "Timeout for workload rollouts, as a duration string",
	},
	{
		Key: "clusterSize", Env: "ATE_INSTALL_CLUSTER_SIZE", Flag: "cluster-size", Kind: KindString,
		Default: ClusterSizeSize0,
		Usage:   "Coarse-grained sizing of Substrate: size0 or size10",
	},
	{
		Key: "cordonSystemInfraComponents", Env: "ATE_INSTALL_CORDON_SYSTEM_INFRA_COMPONENTS", Flag: "cordon-system-infra-components",
		Kind: KindBool, Default: "false",
		Usage: "Keep the system infra components off the worker nodes. Assumes a small shared pool labeled " +
			"and tainted ate.dev/workloadType=ate-system-infra:NoSchedule, and a one-node pool " +
			"labeled and tainted ate.dev/workloadType=ate-postgres:NoSchedule for postgres alone",
	},
	{
		Key: "fakeDataPlane.enabled", Env: "ATE_INSTALL_FAKE_DATA_PLANE", Flag: "fake-data-plane",
		Kind: KindBool, Default: "false",
		Usage: "Install the fake data plane for control-plane benchmarks: fake-atelet in place of " +
			"atelet, and fake-workersync in place of ate-controller. Actors do not exist; never " +
			"use it on a cluster that serves real actors",
	},
	{
		Key: "pprof", Env: "ATE_INSTALL_PPROF", Flag: "pprof", Kind: KindString,
		Default: PprofOff,
		Usage: "Enable opt-in Go pprof servers via components/pprof " +
			"(off, on, contention; never use on a cluster that serves real actors)",
	},
	{
		// Comma-separated, as the router's own flag is. The value is carried
		// as written and split where it is used.
		Key: "ingressAllowedSPIFFEIDs", Env: "ATE_INGRESS_ALLOWED_SPIFFE_IDS", Flag: "ingress-allowed-spiffe-ids",
		Kind: KindString,
		Usage: "SPIFFE IDs (exact match, comma-separated) of the clients the ingress router lets reach actors; " +
			"any listed client may reach any actor. Unset, no client may reach actors through the router. " +
			"The podidentity signer issues spiffe://cluster.local/ns/<namespace>/sa/<service-account>",
	},
	{
		Key: "otlpEndpoint", Env: "ATE_OTLP_ENDPOINT", Flag: "otlp-endpoint", Kind: KindString,
		Usage: "Send control plane telemetry to this OTLP collector instead of the cluster default",
	},

	{
		// Comma-separated, as the components' own --preview flag is. The
		// value is carried as written and split where it is used.
		Key: "preview", Env: "ATE_PREVIEW", Flag: "preview", Kind: KindString,
		Usage: "Preview gates every substrate component runs with, comma-separated; ALL enables all",
	},

	{
		Key: "benchmark.actorMemory", Env: "BENCHMARK_ACTOR_MEMORY", Flag: "benchmark-actor-memory",
		Kind:  KindString,
		Usage: "Memory limit for benchmark actors",
	},
	{
		Key: "record.dir", Env: "ATE_RECORD_DIR", Flag: "record-dir", Kind: KindString,
		Usage: "Directory install records are written to (default: the user cache directory)",
	},
	{
		Key: "demo.anthropicAPIKey", Env: "ANTHROPIC_API_KEY",
		Kind: KindString, Secret: true,
		Usage: "API key required by the claude-code-multiplex demo",
	},
}

// kindEnabledKey is resolved before the rest, because whether to source the
// developer environment depends on it.
const kindEnabledKey = "kindCluster.enabled"

// scoped holds the settings commands registered for themselves, in
// registration order.
var scoped []Setting

// byKey indexes Registry and everything RegisterCommand has added.
var byKey = func() map[string]Setting {
	m := make(map[string]Setting, len(Registry))
	for _, s := range Registry {
		m[s.Key] = s
	}
	return m
}()

// RegisterCommand records settings owned by one command, to be called from the
// owning package's init. A command declares its own configuration rather than
// a central list growing a line for every command, which is how demos.Register
// already works.
//
// It does not validate. A panic here would fire during package initialization,
// before any test could observe it, and would abort the test binary instead of
// failing a test. Validate reports the same problems and is callable.
func RegisterCommand(settings ...Setting) {
	for _, s := range settings {
		scoped = append(scoped, s)
		byKey[s.Key] = s
	}
}

// All returns every setting, installer-owned and command-registered, in
// declaration order. The file and the environment read this, so a
// configuration document parses identically whichever subcommand runs.
func All() []Setting {
	out := make([]Setting, 0, len(Registry)+len(scoped))
	out = append(out, Registry...)
	return append(out, scoped...)
}

// Validate reports duplicate names and missing channels across the merged set.
//
// It cannot run inside package config's own tests: the settings it is meant to
// catch are registered by the command packages, which config does not import.
// The caller is the test in package main, which imports the whole command tree,
// and Execute, so a bad registration fails at startup.
func Validate() error {
	var problems []string
	for _, field := range []struct {
		name string
		get  func(Setting) string
		// omittable reports whether this setting is allowed to leave the
		// channel undeclared.
		omittable func(Setting) bool
	}{
		{name: "key", get: func(s Setting) string { return s.Key }},
		{name: "environment variable", get: func(s Setting) string { return s.Env }},
		{
			name: "flag", get: func(s Setting) string { return s.Flag },
			omittable: func(s Setting) bool { return s.Secret },
		},
	} {
		seen := map[string]string{}
		for _, s := range All() {
			v := field.get(s)
			if v == "" {
				if field.omittable != nil && field.omittable(s) {
					continue
				}
				problems = append(problems,
					fmt.Sprintf("setting %q has no %s", s.Key, field.name))
				continue
			}
			if prev, dup := seen[v]; dup {
				problems = append(problems,
					fmt.Sprintf("%s %q is claimed by both %s and %s", field.name, v, prev, s.Key))
			}
			seen[v] = s.Key
		}
	}
	// A command line is visible in `ps` to every user on the host and is
	// written to shell history, so a credential must not be settable there.
	// Secrets are supplied through the environment or a file an operator can
	// permission.
	for _, s := range All() {
		if s.Secret && s.Flag != "" {
			problems = append(problems,
				fmt.Sprintf("secret setting %q declares flag %q; a credential must not be a flag",
					s.Key, s.Flag))
		}
	}

	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("invalid setting registry:\n  %s", strings.Join(problems, "\n  "))
	}
	return nil
}

// Channels names every way the setting can be supplied.
//
// Errors raised where no resolved value is at hand use it, because the reader
// may know only one of the three: telling someone who configures by file to
// set an environment variable sends them to the wrong place. A setting with
// no flag -- a secret -- names the two it has.
func (s Setting) Channels() string {
	if s.Flag == "" {
		return fmt.Sprintf("%s or config.%s", s.Env, s.Key)
	}
	return fmt.Sprintf("%s, config.%s or --%s", s.Env, s.Key, s.Flag)
}

// channelsFor names the channels of a registered key, for a caller holding
// the key rather than the setting. An unregistered key yields "", which only
// happens if a caller names a key the registry does not declare.
func channelsFor(key string) string {
	s, ok := Lookup(key)
	if !ok {
		return ""
	}
	return s.Channels()
}

// Lookup returns the setting with the given canonical key.
func Lookup(key string) (Setting, bool) {
	s, ok := byKey[key]
	return s, ok
}

// Keys returns every canonical key, sorted.
func Keys() []string {
	all := All()
	out := make([]string, 0, len(all))
	for _, s := range all {
		out = append(out, s.Key)
	}
	sort.Strings(out)
	return out
}

// BindFlags registers the settings that belong to no single command, as
// persistent flags on the root.
//
// Call it at the point flags are wired rather than capturing All() earlier: a
// command registers its settings in its own init, and package initialization
// order puts that before the command tree is built, not before this package
// loads.
func BindFlags(fs *pflag.FlagSet) {
	for _, s := range All() {
		if s.bindable() && len(s.Commands) == 0 {
			bind(fs, s)
		}
	}
}

// BindCommandFlags registers the settings scoped to one command path, on that
// command's own flag set. A setting naming several paths is bound to each: one
// setting with two bindings, not two settings.
func BindCommandFlags(path string, fs *pflag.FlagSet) {
	for _, s := range All() {
		if s.bindable() && slices.Contains(s.Commands, path) {
			bind(fs, s)
		}
	}
}

// bindable reports whether the setting gets a command-line flag.
//
// A secret never does, whatever its declaration says. Validate reports a
// secret that names a flag as a registry defect, but the rule is enforced
// here as well because here is where the exposure would happen: Validate
// runs once at startup, and a caller that builds the command tree without it
// would otherwise put a credential in `ps` and in shell history.
func (s Setting) bindable() bool { return s.Flag != "" && !s.Secret }

// bind registers one flag with the setting's declared default, so --help
// prints it. Callers skip a setting bindable rejects.
//
// This does not confuse a default with a supplied value: pflag sets Changed
// only from Set, never from registration, and Resolve reads a flag only when
// Changed reports true.
//
// Only bools get a typed flag. Ints and durations register as strings so that
// Setting.parse is the one thing deciding what they accept: pflag's Int reads
// base 0, so it takes "0x10" as 16 where parse rejects it, and its errors name
// no canonical key. One vocabulary across all three channels is worth more
// than the type shown in help.
func bind(fs *pflag.FlagSet, s Setting) {
	if s.Kind == KindPathList {
		fs.Var(&pathListFlag{}, s.Flag, s.Usage)
		return
	}
	if s.Kind == KindBool {
		// An empty Default yields nil from parse; the assertion then gives
		// false, which is right for a bool with no declared default.
		def, _ := s.parse(s.Default)
		b, _ := def.(bool)
		fs.Bool(s.Flag, b, s.Usage)
		return
	}
	fs.String(s.Flag, s.Default, s.Usage)
}

// parse converts a raw string to the setting's kind, returning a message that
// names the setting rather than the raw value's type.
func (s Setting) parse(raw string) (any, error) {
	switch s.Kind {
	case KindBool:
		switch raw {
		case "true", "1":
			return true, nil
		case "false", "0", "":
			return false, nil
		}
		return nil, fmt.Errorf("%s must be true or false, got %q", s.Key, raw)
	case KindInt:
		// Atoi rather than Sscanf: Sscanf stops at the first character it
		// cannot read and reports success for the prefix, so "3x" would be 3
		// and "2.5" would be 2. pflag rejects both, and a value one channel
		// accepts and another rejects cannot round-trip through a record.
		n, err := strconv.Atoi(raw)
		if err != nil {
			return nil, fmt.Errorf("%s must be an integer, got %q", s.Key, raw)
		}
		return n, nil
	case KindDuration:
		d, err := time.ParseDuration(raw)
		if err != nil {
			return nil, fmt.Errorf("%s must be a duration such as 60s or 5m, got %q", s.Key, raw)
		}
		return d, nil
	case KindPathList:
		paths := filepath.SplitList(raw)
		if slices.Contains(paths, "") {
			return nil, fmt.Errorf("%s must not contain an empty path, got %q", s.Key, raw)
		}
		return paths, nil
	default:
		return raw, nil
	}
}

// pathListFlag collects a repeated flag into a KindPathList value.
type pathListFlag struct {
	paths []string
}

func (f *pathListFlag) Set(v string) error {
	if v == "" {
		return errors.New("must not be empty")
	}
	if strings.ContainsRune(v, os.PathListSeparator) {
		return fmt.Errorf("must name one path, without %q", os.PathListSeparator)
	}
	f.paths = append(f.paths, v)
	return nil
}

func (f *pathListFlag) String() string {
	return strings.Join(f.paths, string(os.PathListSeparator))
}

func (f *pathListFlag) Type() string { return "pathList" }
