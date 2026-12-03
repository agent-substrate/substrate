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

package authz

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgxpool"
	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/language/pkg/go/transformer"
	"github.com/openfga/openfga/pkg/server"
	"github.com/openfga/openfga/pkg/storage/postgres"
	"github.com/openfga/openfga/pkg/storage/sqlcommon"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// defaultStoreName is the name of the OpenFGA store managed by Substrate.
	defaultStoreName = "substrate"

	// GlobalRootObject is the singleton global scope object identifier in OpenFGA.
	GlobalRootObject = "global:root"

	RoleOwner  = "owner"
	RoleEditor = "editor"
	RoleViewer = "viewer"

	RoleController       = "controller"
	RoleEgressGateway    = "egress_gateway"
	RoleIngressRouter    = "ingress_router"
	RoleAPIServerSidecar = "api_server_sidecar"

	RelationCanCreateAtespace       = "can_create_atespace"
	RelationCanListAtespaces        = "can_list_atespaces"
	RelationCanCreateActor          = "can_create_actor"
	RelationCanListActors           = "can_list_actors"
	RelationCanCreateActorTemplate  = "can_create_actor_template"
	RelationCanListActorTemplates   = "can_list_actor_templates"
	RelationCanCreateWorker         = "can_create_worker"
	RelationCanListWorkers          = "can_list_workers"
	RelationCanGet                  = "can_get"
	RelationCanUseTemplate          = "can_use_template"
	RelationCanUpdate               = "can_update"
	RelationCanDelete               = "can_delete"
	RelationCanResume               = "can_resume"
	RelationCanSuspend              = "can_suspend"
	RelationCanRevert               = "can_revert"
	RelationCanDrain                = "can_drain"
	RelationCanListActorAssignments = "can_list_actor_assignments"
	RelationCanCreateAccessPolicy   = "can_create_access_policy"
	RelationCanGetAccessPolicy      = "can_get_access_policy"
	RelationCanUpdateAccessPolicy   = "can_update_access_policy"
	RelationCanDeleteAccessPolicy   = "can_delete_access_policy"
	RelationCanCreateEgressPolicy   = "can_create_egress_policy"
	RelationCanGetEgressPolicy      = "can_get_egress_policy"
	RelationCanUpdateEgressPolicy   = "can_update_egress_policy"
	RelationCanDeleteEgressPolicy   = "can_delete_egress_policy"
	RelationCanCreateTag            = "can_create_tag"
	RelationCanListTags             = "can_list_tags"
	RelationCanUseTag               = "can_use_tag"
	RelationCanListExternalVolumes  = "can_list_external_volumes"
	RelationCanMintActorJWT         = "can_mint_actor_jwt"
	RelationCanMintActorCertificate = "can_mint_actor_certificate"

	RelationCanCreateCSIDriver           = "can_create_csi_driver"
	RelationCanListCSIDrivers            = "can_list_csi_drivers"
	RelationCanCreateExternalVolumeClass = "can_create_external_volume_class"
	RelationCanListExternalVolumeClasses = "can_list_external_volume_classes"
	RelationCanListUsableExternalVolumes = "can_list_usable_external_volumes"
	RelationCanGetReferencePolicy        = "can_get_reference_policy"
	RelationCanCreateReferencePolicy     = "can_create_reference_policy"
	RelationCanUpdateReferencePolicy     = "can_update_reference_policy"
	RelationCanDeleteReferencePolicy     = "can_delete_reference_policy"

	// maxTuplesPerWrite is OpenFGA's default maximum number of tuples allowed in a single Write request.
	maxTuplesPerWrite = 100
)

type bypassKey struct{}

// WithBypass returns a context that bypasses runtime authorization checks (for internal system reconcilers).
func WithBypass(ctx context.Context) context.Context {
	return context.WithValue(ctx, bypassKey{}, true)
}

// IsBypassed reports whether ctx has authorization checks bypassed.
func IsBypassed(ctx context.Context) bool {
	v, _ := ctx.Value(bypassKey{}).(bool)
	return v
}

var tupleReplacer = strings.NewReplacer(
	"%", "%25",
	":", "%3A",
	"#", "%23",
	" ", "%20",
	"*", "%2A",
)

// objectIDReplacer escapes resource names in OpenFGA object IDs. Unlike
// tupleReplacer it also escapes '/', which separates the atespace from the
// name in atespaced object IDs, so each ID names exactly one resource.
var objectIDReplacer = strings.NewReplacer(
	"%", "%25",
	":", "%3A",
	"#", "%23",
	" ", "%20",
	"*", "%2A",
	"/", "%2F",
)

// AtespaceObject formats an atespace name as an OpenFGA object string.
func AtespaceObject(name string) string {
	return "atespace:" + objectIDReplacer.Replace(name)
}

// WorkerObject formats a worker name as an OpenFGA object string. Workers are
// global-scoped.
func WorkerObject(name string) string {
	return "worker:" + objectIDReplacer.Replace(name)
}

// CSIDriverObject formats a CSI driver name as an OpenFGA object string.
// CSI drivers are global-scoped.
func CSIDriverObject(name string) string {
	return "csi_driver:" + objectIDReplacer.Replace(name)
}

// ExternalVolumeClassObject formats an external volume class name as an
// OpenFGA object string. External volume classes are global-scoped.
func ExternalVolumeClassObject(name string) string {
	return "external_volume_class:" + objectIDReplacer.Replace(name)
}

// ActorObject formats an actor as an OpenFGA object string.
func ActorObject(atespace, name string) string {
	return "actor:" + atespacedID(atespace, name)
}

// ActorTemplateObject formats an actor template as an OpenFGA object string.
func ActorTemplateObject(atespace, name string) string {
	return "actor_template:" + atespacedID(atespace, name)
}

// TagObject formats a tag as an OpenFGA object string.
func TagObject(atespace, name string) string {
	return "tag:" + atespacedID(atespace, name)
}

// ExternalVolumeObject formats an external volume as an OpenFGA object string.
func ExternalVolumeObject(atespace, name string) string {
	return "external_volume:" + atespacedID(atespace, name)
}

// atespacedID formats the object ID of an atespaced resource as
// "<atespace>/<name>". contextualTuples parses the atespace back out of it.
func atespacedID(atespace, name string) string {
	return objectIDReplacer.Replace(atespace) + "/" + objectIDReplacer.Replace(name)
}

// formatUser formats a principal ID as a valid OpenFGA user string.
// OpenFGA disallows ':', '#', whitespace, and treats '*' as a public wildcard;
// these characters (plus '%') are percent-encoded to prevent collisions and
// wildcard injection while preserving '/', '@', '.', '-', and '_'.
func formatUser(id string) string {
	return "user:" + tupleReplacer.Replace(id)
}

// FormatMember validates a policy member string (such as "user:alice@example.com")
// and returns the percent-encoded OpenFGA user string. Control characters are
// rejected because OpenFGA does not accept them in tuple user IDs.
func FormatMember(member string) (string, error) {
	id, ok := strings.CutPrefix(member, "user:")
	if !ok || strings.TrimSpace(id) == "" {
		return "", fmt.Errorf("member %q must have non-empty \"user:<id>\" format", member)
	}
	if id == "*" {
		return "", fmt.Errorf("wildcard member %q is not allowed", member)
	}
	if strings.ContainsFunc(id, unicode.IsControl) {
		return "", fmt.Errorf("member %q must not contain control characters", member)
	}
	return formatUser(id), nil
}

//go:embed model.fga
var modelDSL string

const (
	// checkCacheLimit bounds OpenFGA's tuple iterator cache. Stored tuples
	// live only on global:root and atespace:<name>; per-actor CheckQueryCache
	// stays disabled because 1M+ unique actor names and contextual tuples
	// churn multi-GiB heaps with low hit rates and multi-hop TTL staleness.
	checkCacheLimit = 16_384
)

// splitCacheTTL divides the total peer-staleness budget across Authorizer's
// scope-level Check cache and OpenFGA's tuple iterator cache so that even a
// scope probe served from an iterator entry near expiry cannot extend
// cross-replica staleness beyond total.
func splitCacheTTL(total time.Duration) (scopeTTL, iteratorTTL time.Duration) {
	if total <= 0 {
		return 0, 0
	}
	iteratorTTL = total / 2
	scopeTTL = total - iteratorTTL
	return scopeTTL, iteratorTTL
}

// NewOpenFGAServer creates an embedded OpenFGA server backed by a transaction-aware
// PostgreSQL datastore on pool with in-memory caching disabled. Calling Close on
// the returned server stops OpenFGA's background workers without closing pool.
func NewOpenFGAServer(pool *pgxpool.Pool) (*server.Server, error) {
	fgaServer, _, err := NewOpenFGAServerWithCache(pool, 0)
	return fgaServer, err
}

// NewOpenFGAServerWithCache creates an embedded OpenFGA server on pool. When
// cacheTTL > 0, it enables a bounded tuple iterator cache and returns a
// CheckCache handle to pass to New via WithCheckCache, splitting cacheTTL
// evenly between the iterator cache and Authorizer's scope-level Check cache
// so worst-case peer staleness stays within cacheTTL. When cacheTTL == 0, the
// returned *CheckCache is nil.
func NewOpenFGAServerWithCache(pool *pgxpool.Pool, cacheTTL time.Duration) (*server.Server, *CheckCache, error) {
	if pool == nil {
		return nil, nil, fmt.Errorf("postgres pool must not be nil")
	}
	if cacheTTL < 0 {
		return nil, nil, fmt.Errorf("authz cache TTL must not be negative: %s", cacheTTL)
	}
	rawDatastore, err := postgres.NewWithDB(pool, nil, sqlcommon.NewConfig())
	if err != nil {
		return nil, nil, fmt.Errorf("creating OpenFGA postgres adapter: %w", err)
	}
	var cache *checkCache
	opts := []server.OpenFGAServiceV1Option{
		server.WithCheckQueryCacheEnabled(false),
		server.WithCacheControllerEnabled(false),
	}
	if cacheTTL > 0 {
		scopeTTL, iteratorTTL := splitCacheTTL(cacheTTL)
		cache, err = newCheckCache(checkCacheLimit, scopeTTL)
		if err != nil {
			return nil, nil, fmt.Errorf("creating OpenFGA check cache: %w", err)
		}
		opts = append(opts, server.WithCheckCache(cache))
		if iteratorTTL > 0 {
			opts = append(opts,
				server.WithCheckIteratorCacheEnabled(true),
				server.WithCheckIteratorCacheTTL(iteratorTTL),
			)
		}
	}
	opts = append(opts, server.WithDatastore(newTransactionalDatastore(rawDatastore, cache)))
	fgaServer, err := server.NewServerWithOpts(opts...)
	if err != nil {
		if cache != nil {
			cache.Stop()
		}
		return nil, nil, fmt.Errorf("creating OpenFGA server: %w", err)
	}
	if cache == nil {
		return fgaServer, nil, nil
	}
	return fgaServer, &CheckCache{inner: cache}, nil
}

// EnsureStoreAndModel ensures the default OpenFGA store and checked-in authorization model
// are provisioned on fgaServer (serialized across replicas via a PostgreSQL
// advisory lock on pool) and returns the provisioned (storeID, modelID).
func EnsureStoreAndModel(ctx context.Context, pool *pgxpool.Pool, fgaServer *server.Server) (string, string, error) {
	if pool == nil {
		return "", "", fmt.Errorf("postgres pool must not be nil")
	}
	if fgaServer == nil {
		return "", "", fmt.Errorf("fgaServer must not be nil")
	}

	unlock, err := acquireInitLock(ctx, pool)
	if err != nil {
		return "", "", err
	}
	defer unlock()

	storeID, modelID, err := ensureStoreAndModel(ctx, fgaServer)
	if err != nil {
		return "", "", fmt.Errorf("initializing OpenFGA store and model: %w", err)
	}

	slog.InfoContext(ctx, "OpenFGA store and model ready",
		slog.String("store_id", storeID),
		slog.String("model_id", modelID),
	)

	return storeID, modelID, nil
}

// SystemPrincipals holds the mTLS SPIFFE IDs of Substrate's own components.
// The Authorizer grants each one its system component role on global:root on
// every check, independent of any stored AccessPolicy.
// An empty gateway list leaves that role with no holder.
type SystemPrincipals struct {
	ControllerSPIFFEID       string
	EgressGatewaySPIFFEIDs   []string
	IngressRouterSPIFFEIDs   []string
	APIServerSidecarSPIFFEID string
}

// Option configures New.
type Option func(*newOptions)

type newOptions struct {
	cache *checkCache
}

// WithCheckCache wires the CheckCache returned by NewOpenFGAServerWithCache
// into the Authorizer and PolicyManager created by New. Passing nil is a no-op.
func WithCheckCache(cache *CheckCache) Option {
	return func(o *newOptions) {
		if cache != nil {
			o.cache = cache.inner
		}
	}
}

// New provisions the default OpenFGA store and authorization model via
// EnsureStoreAndModel and returns the read-path Authorizer and write-path
// PolicyManager. bootstrapOwners are principal IDs (with or without the
// "user:" prefix) that the Authorizer treats as owners of global:root on every
// check, independent of any stored AccessPolicy.
func New(ctx context.Context, pool *pgxpool.Pool, fgaServer *server.Server, bootstrapOwners []string, system SystemPrincipals, opts ...Option) (*Authorizer, *PolicyManager, error) {
	var cfg newOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	owners, err := parseBootstrapOwners(bootstrapOwners)
	if err != nil {
		return nil, nil, err
	}
	systemPrincipals, err := parseSystemPrincipals(system)
	if err != nil {
		return nil, nil, err
	}
	storeID, modelID, err := EnsureStoreAndModel(ctx, pool, fgaServer)
	if err != nil {
		return nil, nil, err
	}
	authorizer := &Authorizer{
		fgaServer:        fgaServer,
		storeID:          storeID,
		modelID:          modelID,
		bootstrapOwners:  owners,
		systemPrincipals: systemPrincipals,
		cache:            cfg.cache,
	}
	policyManager := &PolicyManager{
		fgaServer: fgaServer,
		storeID:   storeID,
		modelID:   modelID,
		cache:     cfg.cache,
	}
	return authorizer, policyManager, nil
}

// parseBootstrapOwners validates principal IDs and returns the set of their
// OpenFGA user strings.
func parseBootstrapOwners(ids []string) (map[string]struct{}, error) {
	owners := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		user, err := FormatMember("user:" + strings.TrimPrefix(strings.TrimSpace(id), "user:"))
		if err != nil {
			return nil, fmt.Errorf("invalid bootstrap owner %q: %w", id, err)
		}
		owners[user] = struct{}{}
	}
	return owners, nil
}

// parseSystemPrincipals validates system's SPIFFE IDs and maps each OpenFGA
// user string to the system component roles it holds.
func parseSystemPrincipals(system SystemPrincipals) (map[string][]string, error) {
	type binding struct {
		role     string
		spiffeID string
	}
	bindings := []binding{
		{role: RoleController, spiffeID: system.ControllerSPIFFEID},
		{role: RoleAPIServerSidecar, spiffeID: system.APIServerSidecarSPIFFEID},
	}
	for _, id := range system.IngressRouterSPIFFEIDs {
		bindings = append(bindings, binding{role: RoleIngressRouter, spiffeID: id})
	}
	for _, id := range system.EgressGatewaySPIFFEIDs {
		bindings = append(bindings, binding{role: RoleEgressGateway, spiffeID: id})
	}
	out := make(map[string][]string, len(bindings))
	for _, b := range bindings {
		if _, err := spiffeid.FromString(b.spiffeID); err != nil {
			return nil, fmt.Errorf("invalid %s SPIFFE ID %q: %w", b.role, b.spiffeID, err)
		}
		user, err := FormatMember("user:" + b.spiffeID)
		if err != nil {
			return nil, fmt.Errorf("invalid %s SPIFFE ID %q: %w", b.role, b.spiffeID, err)
		}
		out[user] = append(out[user], b.role)
	}
	return out, nil
}

// ateFGAInitLockID is a 64-bit identifier ("atefga") for serializing
// OpenFGA store provisioning across replicas.
const ateFGAInitLockID = int64(0x6174656667610000) // "atefga\0\0"

func acquireInitLock(ctx context.Context, pool *pgxpool.Pool) (func(), error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquiring connection for OpenFGA init lock: %w", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, ateFGAInitLockID); err != nil {
		conn.Release()
		return nil, fmt.Errorf("acquiring OpenFGA init advisory lock: %w", err)
	}
	return func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, ateFGAInitLockID)
		conn.Release()
	}, nil
}

// ensureStoreAndModel compiles the embedded model.fga DSL into an OpenFGA proto,
// finds or creates the default store, and ensures the authorization model matches
// the current schema. If an identical model already exists in the store, its ID
// is reused; otherwise, the new model is written and its ID is returned.
func ensureStoreAndModel(ctx context.Context, srv *server.Server) (string, string, error) {
	modelProto, err := transformer.TransformDSLToProto(modelDSL)
	if err != nil {
		return "", "", fmt.Errorf("transform model.fga DSL to proto: %w", err)
	}

	storeID, err := findOrCreateStore(ctx, srv, defaultStoreName)
	if err != nil {
		return "", "", err
	}

	modelsResp, err := srv.ReadAuthorizationModels(ctx, &openfgav1.ReadAuthorizationModelsRequest{
		StoreId:  storeID,
		PageSize: wrapperspb.Int32(1),
	})
	if err != nil {
		return "", "", fmt.Errorf("read existing authorization models: %w", err)
	}

	if len(modelsResp.GetAuthorizationModels()) > 0 {
		latest := modelsResp.GetAuthorizationModels()[0]
		if modelsEqual(latest, modelProto) {
			return storeID, latest.GetId(), nil
		}
	}

	writeResp, err := srv.WriteAuthorizationModel(ctx, &openfgav1.WriteAuthorizationModelRequest{
		StoreId:         storeID,
		SchemaVersion:   modelProto.GetSchemaVersion(),
		TypeDefinitions: modelProto.GetTypeDefinitions(),
		Conditions:      modelProto.GetConditions(),
	})
	if err != nil {
		return "", "", fmt.Errorf("write authorization model: %w", err)
	}

	return storeID, writeResp.GetAuthorizationModelId(), nil
}

// findOrCreateStore looks up an existing OpenFGA store by name across all pages.
// If found, its existing store ID is returned to ensure idempotency across restarts.
// If no store with the given name exists, a new store is created and returned.
func findOrCreateStore(ctx context.Context, srv *server.Server, name string) (string, error) {
	var continuationToken string
	for {
		listResp, err := srv.ListStores(ctx, &openfgav1.ListStoresRequest{
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return "", fmt.Errorf("list stores: %w", err)
		}
		for _, st := range listResp.GetStores() {
			if st.GetName() == name {
				return st.GetId(), nil
			}
		}
		if listResp.GetContinuationToken() == "" {
			break
		}
		continuationToken = listResp.GetContinuationToken()
	}

	createResp, err := srv.CreateStore(ctx, &openfgav1.CreateStoreRequest{
		Name: name,
	})
	if err != nil {
		return "", fmt.Errorf("create store %q: %w", name, err)
	}
	return createResp.GetId(), nil
}

func modelsEqual(existing, desired *openfgav1.AuthorizationModel) bool {
	if existing.GetSchemaVersion() != desired.GetSchemaVersion() {
		return false
	}
	a := &openfgav1.AuthorizationModel{
		SchemaVersion:   existing.GetSchemaVersion(),
		TypeDefinitions: existing.GetTypeDefinitions(),
		Conditions:      existing.GetConditions(),
	}
	b := &openfgav1.AuthorizationModel{
		SchemaVersion:   desired.GetSchemaVersion(),
		TypeDefinitions: desired.GetTypeDefinitions(),
		Conditions:      desired.GetConditions(),
	}
	return proto.Equal(a, b)
}
