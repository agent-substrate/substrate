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
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/kustomize/api/konfig"
	"sigs.k8s.io/kustomize/api/types"

	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/internal/actoridjwt"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

// ConfigPathEnv names the configuration document when --config is not given.
const ConfigPathEnv = "ATE_CONFIG"

// LoadOptions carries the inputs that select where configuration comes from,
// as opposed to the settings themselves.
type LoadOptions struct {
	// ConfigPath is the --config document. Empty falls back to $ATE_CONFIG,
	// and then to no file layer.
	ConfigPath string
	// NoDevEnv skips sourcing .ate-dev-env.sh even when it exists.
	NoDevEnv bool
}

// LoadFlags resolves the effective configuration from a bound flag set.
//
// Precedence, lowest to highest: .ate-dev-env.sh, the process environment, the
// configuration file, then flags. The file outranks the environment because it
// is the artifact an operator owns and reviews; ambient state must not silently
// outrank it.
func LoadFlags(fs *pflag.FlagSet, o LoadOptions) (*Config, error) {
	root, err := RepoRoot()
	if err != nil {
		return nil, err
	}

	env := environ()

	// The document is parsed before the Kind question is answered, because it
	// is one of the channels that answers it. Parsing reads only the file, so
	// nothing here depends on the environment it precedes.
	var file *File
	if path := configPathFrom(o); path != "" {
		if file, err = ParseFile(path); err != nil {
			return nil, err
		}
	}

	kind := resolveKind(fs, file, env)
	if err := mergeDevEnv(root, env, o.NoDevEnv, kind); err != nil {
		return nil, err
	}

	res, err := Resolve(fs, ResolveOptions{File: file, Env: env})
	if err != nil {
		return nil, err
	}
	cfg, err := buildConfig(root, env, res)
	if err != nil {
		return nil, err
	}
	if file != nil {
		cfg.HasInstallRecord = file.hasMetadata
		cfg.FailedInstallRecord = file.failedInstall
		cfg.RecordedSubstrateVersion = file.SubstrateVersion
	}
	return cfg, nil
}

// configPathFrom picks the configuration document, flag over environment.
//
// A relative path resolves against the working directory. ParseFile reports
// the absolute path it tried, so a path that meant something else from the
// caller's directory is visible in the error rather than silently missing.
func configPathFrom(o LoadOptions) string {
	if o.ConfigPath != "" {
		return o.ConfigPath
	}
	return os.Getenv(ConfigPathEnv)
}

// resolveKind answers the Kind question before the dev environment is sourced,
// because whether to source it depends on the answer.
//
// It layers the same channels in the same order Resolve does, off the same
// registry entry. Answering it from the flag and the environment alone would
// make a document that selects Kind still source .ate-dev-env.sh, pointing a
// local install at the GKE project the file names.
func resolveKind(fs *pflag.FlagSet, file *File, env map[string]string) bool {
	s, ok := Lookup(kindEnabledKey)
	if !ok {
		return false
	}
	asBool := func(raw string) (bool, bool) {
		v, err := s.parse(raw)
		if err != nil {
			// Reported by Resolve, which sees the same value moments later.
			return false, false
		}
		b, _ := v.(bool)
		return b, true
	}

	if fs != nil && fs.Changed(s.Flag) {
		// Read even when false: --kind=false is a deliberate override of an
		// inherited variable, not an absence.
		if b, err := fs.GetBool(s.Flag); err == nil {
			return b
		}
	}
	if file != nil {
		if raw, present := file.Get(s.Key); present {
			if b, valid := asBool(raw); valid {
				return b
			}
		}
	}
	if raw, present := env[s.Env]; present {
		if b, valid := asBool(raw); valid {
			return b
		}
	}
	return false
}

// mergeDevEnv layers .ate-dev-env.sh underneath the process environment.
//
// Sourcing is skipped for Kind installs: the GKE-shaped variables in a
// developer's file would otherwise point a local install at a cloud project.
func mergeDevEnv(root string, env map[string]string, noDevEnv, kind bool) error {
	if noDevEnv || kind || os.Getenv("NO_DEV_ENV") != "" {
		return nil
	}
	path := filepath.Join(root, devEnvFile)
	if _, err := os.Stat(path); err != nil {
		return nil
	}
	sourced, err := sourceShellEnv(path, root)
	if err != nil {
		return fmt.Errorf("while sourcing %s: %w", devEnvFile, err)
	}
	// The process environment still wins: an explicitly exported variable is a
	// deliberate override of the file.
	for k, v := range sourced {
		if _, ok := env[k]; !ok {
			env[k] = v
		}
	}
	return nil
}

// buildConfig projects the resolved settings onto Config.
func buildConfig(root string, env map[string]string, r *Resolved) (*Config, error) {
	// Before the projection, so Config, the report and the record all describe
	// one install rather than Config describing a different one.
	if r.Bool(kindEnabledKey) {
		applyKindDefaults(r)
	}

	rolloutTimeout := r.Duration("rolloutTimeout")
	if r.Supplied("rolloutTimeout") && rolloutTimeout <= 0 {
		// kubectl reads --timeout=0 as "wait forever"; ate-setup does not offer
		// an unbounded wait, so say so rather than silently meaning the opposite.
		v, _ := r.Value("rolloutTimeout")
		return nil, &InvalidError{Value: v, Want: "a positive duration"}
	}

	podcertWorkers := r.Int("podcert.workersPerSigner")
	if r.Supplied("podcert.workersPerSigner") && podcertWorkers < 1 {
		v, _ := r.Value("podcert.workersPerSigner")
		return nil, &InvalidError{Value: v, Want: "a positive integer"}
	}

	envoyConcurrency := r.Int("e2e.envoyConcurrency")
	if r.Supplied("e2e.envoyConcurrency") && envoyConcurrency < 1 {
		v, _ := r.Value("e2e.envoyConcurrency")
		return nil, &InvalidError{Value: v, Want: "a positive integer"}
	}

	egressPEPCacheTTL := r.Duration("atenet.egress.pepCacheTTL")
	if egressPEPCacheTTL < 0 || egressPEPCacheTTL%time.Second != 0 {
		v, _ := r.Value("atenet.egress.pepCacheTTL")
		return nil, &InvalidError{Value: v, Want: "a non-negative whole number of seconds (e.g. 0s, 5s)"}
	}

	components, err := resolveComponents(r)
	if err != nil {
		return nil, err
	}

	kubeconfig, kubeconfigEnv := splitKubeconfig(r)

	// One configured connection serves both pools; both empty selects the
	// bundled PostgreSQL.
	readWriteConnectionString := r.String("ateapi.postgres.readWrite.connectionString")
	ownerConnectionString := r.String("ateapi.postgres.owner.connectionString")
	if ownerConnectionString == "" {
		ownerConnectionString = readWriteConnectionString
	}
	instance, _ := r.Value("ateapi.postgres.cloudsql.instance")
	actorJWTIssuer := r.String("actorJWT.issuer")
	if actorJWTIssuer == "" {
		actorJWTIssuer = installdefaults.ActorJWTIssuer(r.String("namespace"))
	}
	// kubectl-ate, ate-setup's demo steps and the e2e clients fall back to
	// tokens minted from the client ServiceAccount, so making it the default
	// bootstrap owner keeps them working. The deploy warns whenever it is a
	// bootstrap owner.
	bootstrapOwners := r.String("ateapi.authz.bootstrapOwners")
	if bootstrapOwners == "" {
		bootstrapOwners = installdefaults.ClientPrincipal(r.String("namespace"))
	}

	cfg := &Config{
		Root:              root,
		Kind:              r.Bool("kindCluster.enabled"),
		Namespace:         r.String("namespace"),
		Kubeconfig:        kubeconfig,
		Context:           r.String("context"),
		ProjectID:         r.String("gcp.projectID"),
		ClusterName:       r.String("gcp.clusterName"),
		ClusterLocation:   r.String("gcp.clusterLocation"),
		ExpectedJWTIssuer: r.String("ateapi.expectedJWTIssuer"),

		APIAuthzBootstrapOwners:     bootstrapOwners,
		EgressGatewayExtraSPIFFEIDs: splitList(r.String("ateapi.authz.egressGatewayExtraSPIFFEIDs")),
		DefaultEgressGatewayAddress: r.String("ateapi.defaultEgressGatewayAddress"),

		StorageBackend:       r.String("storage.backend"),
		BucketName:           r.String("storage.bucketName"),
		SnapshotLocation:     r.String("storage.snapshotLocation"),
		MicroVMAssetLocation: r.String("storage.microVMAssetLocation"),
		TransferGSAName:      r.String("storage.transferGSAName"),
		KODockerRepo:         r.String("ko.dockerRepo"),
		KODefaultPlatforms:   r.String("ko.defaultPlatforms"),
		ActorJWTAlgorithm:    r.String("actorJWT.algorithm"),
		ActorJWTIssuer:       actorJWTIssuer,
		DockerBuildFlags:     strings.Fields(r.String("docker.buildFlags")),
		Images: images.Source{
			Repo: strings.TrimSuffix(r.String("images.repo"), "/"),
			Tag:  r.String("images.tag"),
		},
		Router:               r.String("atenet.dataplane"),
		NoAtenetRouter:       r.Bool("atenet.router.skip"),
		NoAtenetEgress:       r.Bool("atenet.egress.skip"),
		PostgresSchema:       r.String("ateapi.postgres.schema"),
		PostgresPoolMaxConns: r.String("ateapi.postgres.poolMaxConns"),
		PostgresServerCAFile: r.String("ateapi.postgres.serverCAFile"),
		PostgresStorageClass: r.String("ateapi.postgres.storageClass"),

		PostgresReadWriteConnectionString: readWriteConnectionString,
		PostgresOwnerConnectionString:     ownerConnectionString,
		PostgresReadWriteRole:             r.String("ateapi.postgres.readWrite.role"),
		PostgresOwnerRole:                 r.String("ateapi.postgres.owner.role"),
		// Whether a role was chosen rather than defaulted. Taken from the
		// resolver, which knows about all three channels, rather than from an
		// environment lookup that only sees one.
		PostgresReadWriteRoleSet: r.Supplied("ateapi.postgres.readWrite.role"),
		PostgresOwnerRoleSet:     r.Supplied("ateapi.postgres.owner.role"),
		CloudSQL: CloudSQLConfig{
			Instance: instance.Raw,
			// Any channel may now express "explicitly empty", not just the
			// environment, so a file can clear Cloud SQL.
			InstanceSet: instance.Supplied,
			GSA:         r.String("ateapi.postgres.cloudsql.gsa"),
			IAMAuth:     r.String("ateapi.postgres.cloudsql.iamAuth"),
			IPType:      r.String("ateapi.postgres.cloudsql.ipType"),
		},
		RolloutTimeout:                 rolloutTimeout,
		rolloutTimeoutSet:              r.Supplied("rolloutTimeout"),
		PodcertWorkersPerSigner:        podcertWorkers,
		EnvoyConcurrency:               envoyConcurrency,
		EgressPEPCacheTTL:              egressPEPCacheTTL,
		EgressPEPCacheTTLSet:           r.Supplied("atenet.egress.pepCacheTTL"),
		ClusterSize:                    r.String("clusterSize"),
		CordonSystemInfraComponents:    r.Bool("cordonSystemInfraComponents"),
		FakeDataPlane:                  r.Bool("fakeDataPlane.enabled"),
		E2ETuning:                      r.Bool("e2e.tuning"),
		Pprof:                          r.String("pprof"),
		Components:                     components,
		IngressAllowedSPIFFEIDs:        splitList(r.String("ingressAllowedSPIFFEIDs")),
		AdditionalEgressExtprocService: r.String("atenet.egress.additionalExtprocService"),
		EgressUpstreamCABundle:         parseEgressUpstreamCABundle(r.String("atenet.egress.upstreamCABundleConfigMap")),
		CredentialProviderJSON:         r.String("atenet.egress.credentialProvider"),
		AnthropicAPIKey:                r.String("demo.anthropicAPIKey"),
		OtlpEndpoint:                   r.String("otlpEndpoint"),
		APILogLevel:                    r.String("ateapi.logLevel"),
		BenchmarkActorMemory:           r.String("benchmark.actorMemory"),
		PreviewGates:                   splitList(r.String("preview")),
		kubeconfigEnv:                  kubeconfigEnv,
		shellEnv:                       env,
		resolved:                       r,
	}

	// Default --default-egress-gateway-address to empty when --no-atenet-egress
	// is set.
	if cfg.NoAtenetEgress && !r.Supplied("ateapi.defaultEgressGatewayAddress") {
		cfg.DefaultEgressGatewayAddress = ""
	}

	if err := validateResolved(cfg, r); err != nil {
		return nil, err
	}
	return cfg, nil
}

// resolveComponents makes the component paths absolute and checks each is a
// kustomize Component, so a bad path fails before anything is applied. The
// file already resolved its relative paths against its own directory; the
// flag and the environment resolve against the working directory. The
// absolute paths are written back so the report and the record name them.
func resolveComponents(r *Resolved) ([]string, error) {
	v, _ := r.Value("components")
	paths := r.PathList("components")
	for i, p := range paths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, err
		}
		paths[i] = abs
		if err := checkComponent(abs); err != nil {
			return nil, fmt.Errorf("%s: %w (from %s)", v.Setting.Key, err, v.From.Describe(v.Setting))
		}
	}
	if joined := strings.Join(paths, string(os.PathListSeparator)); joined != v.Raw {
		r.set("components", joined, v.From)
	}
	return paths, nil
}

// checkComponent reports whether dir holds a kustomization of kind Component.
func checkComponent(dir string) error {
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	for _, name := range konfig.RecognizedKustomizationFileNames() {
		path := filepath.Join(dir, name)
		raw, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		var k types.Kustomization
		if err := k.Unmarshal(raw); err != nil {
			return fmt.Errorf("parsing %s: %w", path, err)
		}
		if k.Kind != types.ComponentKind {
			return fmt.Errorf("%s must declare kind: %s, got %q", path, types.ComponentKind, k.Kind)
		}
		return nil
	}
	return fmt.Errorf("%s has no kustomization.yaml", dir)
}

// splitList splits a comma-separated value, dropping empty items, so an empty
// value is no items rather than one empty one.
func splitList(raw string) []string {
	var out []string
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// splitKubeconfig divides the setting into the path handed to client-go and the
// value exported to the shell scripts.
//
// $KUBECONFIG is a PATH-style list, and developers who juggle clusters do set it
// to several files. client-go's explicit path is a single file, so passing such
// a value through makes every command fail. A list is left to the default
// loading rules, which already read $KUBECONFIG and merge its entries.
func splitKubeconfig(r *Resolved) (explicitPath, scriptValue string) {
	v, _ := r.Value("kubeconfig")
	if v.From == OriginFlag || v.From == OriginFile {
		return v.Raw, v.Raw
	}
	if strings.ContainsRune(v.Raw, os.PathListSeparator) {
		return "", v.Raw
	}
	return v.Raw, v.Raw
}

// applyKindDefaults fills the Kind-only settings, leaving alone any a channel
// actually supplied.
//
// The values are written into the resolved set rather than onto Config, so
// that the configuration report and the install record name what the install
// uses. Writing them onto Config alone would report "" for four settings the
// run is about to apply, and leave a Kind record holding nothing but
// kindCluster.enabled -- which replays to whatever the defaults happen to be
// on the next machine and the next release, not to the install it recorded.
func applyKindDefaults(r *Resolved) {
	// A Kind cluster has no GCP project, so the coordinates and the transfer
	// service account are cleared even when the developer environment named
	// them. Only when something did name them: clearing an already-empty
	// setting would report a value as set by the profile when the profile
	// changed nothing.
	for _, key := range []string{"gcp.projectID", "gcp.clusterLocation", "storage.transferGSAName"} {
		if r.String(key) != "" {
			r.set(key, "", OriginKindProfile)
		}
	}

	if r.String("context") == "" {
		r.set("context", "kind-"+r.String("kindCluster.name"), OriginKindProfile)
	}
	if r.String("ko.dockerRepo") == "" {
		r.set("ko.dockerRepo", "localhost:5001", OriginKindProfile)
	}
	// Ambient environment is ignored: a developer's shell or .ate-dev-env.sh
	// points these at GKE and GCS, which a local install must not inherit. A
	// value the caller named on this run in a flag or a configuration file is
	// theirs and is kept.
	if !namedExplicitly(r, "ko.defaultPlatforms") {
		r.set("ko.defaultPlatforms", "linux/"+runtime.GOARCH, OriginKindProfile)
	}
	// Kind stores snapshots in its local rustfs through S3. Unlike the
	// settings above, an ambient value is kept, and validateResolved refuses
	// gcs on kind.
	if !r.Supplied("storage.backend") {
		r.set("storage.backend", StorageBackendS3, OriginKindProfile)
	}
	if !namedExplicitly(r, "storage.bucketName") {
		r.set("storage.bucketName", "ate-snapshots", OriginKindProfile)
	}
	// Follows the bucket, so the location names the one the local rustfs
	// creates rather than a GCS bucket from the developer's environment.
	// Under external the location is in the provider's object store.
	if !namedExplicitly(r, "storage.snapshotLocation") && r.String("storage.backend") != StorageBackendExternal {
		r.set("storage.snapshotLocation", "gs://"+r.String("storage.bucketName")+"/", OriginKindProfile)
	}
}

// validateStorageBackend checks the backend against the cluster and the
// settings it needs.
func validateStorageBackend(cfg *Config, r *Resolved) error {
	backend, _ := r.Value("storage.backend")
	kind, _ := r.Value(kindEnabledKey)
	switch cfg.StorageBackend {
	case StorageBackendGCS:
		if cfg.Kind {
			return &ConflictError{A: backend, B: kind, Why: "kind stores snapshots in its local rustfs through " + StorageBackendS3}
		}
	case StorageBackendS3:
		if !cfg.Kind {
			return &ConflictError{A: backend, B: kind, Why: StorageBackendS3 + " is supported only on kind"}
		}
	case StorageBackendExternal:
		if len(cfg.Components) == 0 {
			components, _ := Lookup("components")
			return fmt.Errorf("%s=%s (from %s) needs a component that configures the objectstore-plugin sidecars: set %s",
				backend.Setting.Key, backend.Raw, backend.From.Describe(backend.Setting), components.Channels())
		}
		if cfg.FakeDataPlane {
			fake, _ := r.Value("fakeDataPlane.enabled")
			return &ConflictError{A: backend, B: fake,
				Why: "fake-atelet takes the storage settings of the in-tree objectstore-plugin"}
		}
	default:
		return &InvalidError{Value: backend, Want: strings.Join(
			[]string{StorageBackendGCS, StorageBackendS3, StorageBackendExternal}, ", ")}
	}
	if cfg.MicroVMAssetLocation != "" && cfg.StorageBackend != StorageBackendExternal {
		location, _ := r.Value("storage.microVMAssetLocation")
		return &ConflictError{A: location, B: backend,
			Why: "ate-setup stages the microVM assets itself on " + cfg.StorageBackend}
	}
	return nil
}

// namedExplicitly reports whether a flag or configuration file supplied the
// setting, as opposed to it arriving from the ambient environment or a default.
func namedExplicitly(r *Resolved, key string) bool {
	v, ok := r.Value(key)
	return ok && (v.From == OriginFlag || v.From == OriginFile)
}

// validateResolved rejects invalid and conflicting settings, naming the channel
// each value came from so the reader knows which one to edit.
func validateResolved(cfg *Config, r *Resolved) error {
	// The repo/tag pairing is checked here rather than in images.Source.Validate
	// because only here is the channel that supplied each half known. A tag on
	// its own would otherwise be discarded in silence, leaving a build from
	// source that looks like the release the tag names.
	repo, _ := r.Value("images.repo")
	tag, _ := r.Value("images.tag")
	switch {
	case cfg.Images.IsPrebuilt() && cfg.Images.Tag == "":
		return &ConflictError{A: repo, B: tag, Why: "a prebuilt image repository needs a tag"}
	case !cfg.Images.IsPrebuilt() && cfg.Images.Tag != "":
		return &ConflictError{A: tag, B: repo,
			Why: "without a repository, images are built from source and the tag names nothing"}
	}

	dataplane, _ := r.Value("atenet.dataplane")
	switch cfg.Router {
	case RouterEnvoy, RouterAgentgateway:
	default:
		return &InvalidError{Value: dataplane, Want: RouterEnvoy + " or " + RouterAgentgateway}
	}
	if err := validateSkippedGateways(cfg, r); err != nil {
		return err
	}

	if ipType, _ := r.Value("ateapi.postgres.cloudsql.ipType"); ipType.Raw != "" {
		switch ipType.Raw {
		case CloudSQLIPTypePrivate, CloudSQLIPTypePublic, CloudSQLIPTypePSC:
		default:
			return &InvalidError{Value: ipType, Want: strings.Join(
				[]string{CloudSQLIPTypePrivate, CloudSQLIPTypePublic, CloudSQLIPTypePSC}, ", ")}
		}
	}

	if err := validateStorageBackend(cfg, r); err != nil {
		return err
	}

	if size, _ := r.Value("clusterSize"); cfg.ClusterSize != ClusterSizeSize0 && cfg.ClusterSize != ClusterSizeSize10 {
		return &InvalidError{Value: size, Want: ClusterSizeSize0 + " or " + ClusterSizeSize10}
	}

	if pprofVal, _ := r.Value("pprof"); cfg.Pprof != PprofOff && cfg.Pprof != PprofOn && cfg.Pprof != PprofContention {
		return &InvalidError{Value: pprofVal, Want: PprofOff + ", " + PprofOn + " or " + PprofContention}
	}

	// The router and ate-api-server reject a malformed ID at startup; catch it
	// before the rollout does.
	for _, id := range cfg.IngressAllowedSPIFFEIDs {
		if _, err := spiffeid.FromString(id); err != nil {
			ids, _ := r.Value("ingressAllowedSPIFFEIDs")
			return &InvalidError{Value: ids, Want: fmt.Sprintf("a comma-separated list of SPIFFE IDs (%q: %v)", id, err)}
		}
	}
	for _, id := range cfg.EgressGatewayExtraSPIFFEIDs {
		if _, err := spiffeid.FromString(id); err != nil {
			ids, _ := r.Value("ateapi.authz.egressGatewayExtraSPIFFEIDs")
			return &InvalidError{Value: ids, Want: fmt.Sprintf("a comma-separated list of SPIFFE IDs (%q: %v)", id, err)}
		}
	}
	// ate-api-server applies the same rule at startup.
	if errs := resources.ValidateHostPort(field.NewPath("ateapi.defaultEgressGatewayAddress"), cfg.DefaultEgressGatewayAddress); len(errs) > 0 {
		address, _ := r.Value("ateapi.defaultEgressGatewayAddress")
		return fmt.Errorf("%w (from %s)", errs.ToAggregate(), address.From.Describe(address.Setting))
	}

	switch cfg.APILogLevel {
	case "", "debug", "info", "warn", "error":
	default:
		level, _ := r.Value("ateapi.logLevel")
		return &InvalidError{Value: level, Want: "debug, info, warn, or error"}
	}

	switch cfg.ActorJWTAlgorithm {
	case "ES256", "RS256":
	default:
		alg, _ := r.Value("actorJWT.algorithm")
		return &InvalidError{Value: alg, Want: "ES256 or RS256"}
	}
	if err := actoridjwt.ValidateIssuer(cfg.ActorJWTIssuer); err != nil {
		issuer, _ := r.Value("actorJWT.issuer")
		return fmt.Errorf("%s: %w (from %s)", issuer.Setting.Key, err, issuer.From.Describe(issuer.Setting))
	}
	if cfg.AdditionalEgressExtprocService != "" {
		extproc, _ := r.Value("atenet.egress.additionalExtprocService")
		if err := validateExtprocService(extproc); err != nil {
			return err
		}
		if cfg.Router != RouterEnvoy {
			return &ConflictError{A: extproc, B: dataplane,
				Why: "an additional ext_proc filter requires dataplane " + RouterEnvoy}
		}
	}
	// Check the raw value. A value with no name, such as "/ca.crt", parses to
	// an empty ConfigMap, which cfg cannot tell from unset.
	if r.String("atenet.egress.upstreamCABundleConfigMap") != "" {
		bundle, _ := r.Value("atenet.egress.upstreamCABundleConfigMap")
		ref := cfg.EgressUpstreamCABundle
		if len(validation.IsDNS1123Subdomain(ref.ConfigMap)) > 0 || len(validation.IsConfigMapKey(ref.Key)) > 0 {
			return &InvalidError{Value: bundle, Want: "a ConfigMap name, or NAME/KEY"}
		}
	}
	// A gate the components do not know makes each of them refuse to start, so
	// catch it here rather than as a failed rollout.
	if err := preview.Verify(cfg.PreviewGates...); err != nil {
		gates, _ := r.Value("preview")
		return fmt.Errorf("%w (from %s)", err, gates.From.Describe(gates.Setting))
	}
	// Parsed here so a malformed provider is rejected with the rest of the
	// configuration rather than part-way through a deploy. Whether one is
	// required at all is the deploy's question, not this one's.
	if cfg.CredentialProviderJSON != "" {
		if _, err := cfg.CredentialProviders(); err != nil {
			// The parser's own message says which part is wrong and what to
			// write instead; only the channel is added. Replacing it with the
			// generic "must be <usage>" would drop the reason.
			provider, _ := r.Value("atenet.egress.credentialProvider")
			return fmt.Errorf("%w (from %s)", err, provider.From.Describe(provider.Setting))
		}
	}
	// ate-api-server exits without a bootstrap owner, so catch it before
	// deploying.
	if strings.Trim(cfg.APIAuthzBootstrapOwners, " ,") == "" {
		owners, _ := r.Value("ateapi.authz.bootstrapOwners")
		return &InvalidError{Value: owners, Want: "a list of at least one bootstrap owner"}
	}
	return nil
}

// validateSkippedGateways rejects a setting that only a skipped gateway reads.
// Accepted, it would configure nothing.
//
// With --no-atenet-router:
//   - --ingress-allowed-spiffe-ids with at least one ID
//
// With --no-atenet-egress:
//   - --experimental-additional-egress-extproc-service with a value
//   - --egress-upstream-ca-bundle-configmap with a value
//   - --e2e-envoy-concurrency with any value
//   - --credential-provider that selects a provider. {"enabled":false} passes
func validateSkippedGateways(cfg *Config, r *Resolved) error {
	conflict := func(key, skipKey, why string) error {
		a, _ := r.Value(key)
		b, _ := r.Value(skipKey)
		return &ConflictError{A: a, B: b, Why: why}
	}
	if cfg.NoAtenetRouter && len(cfg.IngressAllowedSPIFFEIDs) > 0 {
		return conflict("ingressAllowedSPIFFEIDs", "atenet.router.skip",
			"without atenet-router, nothing reads the allowlist")
	}
	if !cfg.NoAtenetEgress {
		return nil
	}
	const skipEgress = "atenet.egress.skip"
	if cfg.AdditionalEgressExtprocService != "" {
		return conflict("atenet.egress.additionalExtprocService", skipEgress,
			"without atenet-egress, nothing takes the ext_proc filter")
	}
	if r.String("atenet.egress.upstreamCABundleConfigMap") != "" {
		return conflict("atenet.egress.upstreamCABundleConfigMap", skipEgress,
			"without atenet-egress, nothing mounts the upstream CA bundle")
	}
	if cfg.EnvoyConcurrency > 0 {
		return conflict("e2e.envoyConcurrency", skipEgress,
			"without atenet-egress, nothing reads the Envoy concurrency")
	}
	// validateResolved reports a provider that does not parse.
	if providers, err := cfg.CredentialProviders(); err == nil && len(providers) > 0 {
		return conflict(credentialProviderKey, skipEgress,
			`without atenet-egress, nothing calls a credential provider; {"enabled":false} selects none`)
	}
	return nil
}
