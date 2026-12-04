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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/openfga/pkg/server"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/cmd/ateapi/internal/store/dockerenv"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
)

func configureDockerEnv(ctx context.Context) error {
	if os.Getenv("DOCKER_HOST") != "" {
		return nil
	}
	output, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}").Output()
	if err != nil {
		return err
	}
	host := strings.TrimSpace(string(output))
	if host == "" {
		return nil
	}
	_ = os.Setenv("DOCKER_HOST", host)
	if os.Getenv("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE") == "" {
		socket := host
		if runtime.GOOS == "darwin" {
			socket = "/var/run/docker.sock"
		}
		_ = os.Setenv("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", socket)
	}
	return nil
}

func startPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	// Without Docker the tests skip locally, but must fail in CI, where a
	// skip would pass the package without running it.
	unavailable := t.Skipf
	if dockerenv.Required() {
		unavailable = t.Fatalf
	}
	if err := configureDockerEnv(ctx); err != nil {
		unavailable("docker is unavailable: %v", err)
	}

	pgContainer, err := postgres.Run(ctx,
		"postgres:18-alpine",
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		unavailable("failed to start postgres container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(pgContainer)
	})

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("getting connection string: %v", err)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatalf("creating pgxpool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	var pingErr error
	for i := 0; i < 30; i++ {
		pingErr = pool.Ping(ctx)
		if pingErr == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if pingErr != nil {
		t.Fatalf("timed out waiting for postgres ping: %v", pingErr)
	}

	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("../store/atepg/migrations"))
	if err != nil {
		t.Fatalf("create goose provider: %v", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("run Substrate and OpenFGA migrations: %v", err)
	}
	return pool
}

func newTestAuthz(t *testing.T, ctx context.Context, pool *pgxpool.Pool) (*server.Server, string, string) {
	t.Helper()
	fgaSrv, err := NewOpenFGAServer(pool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer failed: %v", err)
	}
	t.Cleanup(fgaSrv.Close)
	storeID, modelID, err := EnsureStoreAndModel(ctx, pool, fgaSrv)
	if err != nil {
		t.Fatalf("EnsureStoreAndModel failed: %v", err)
	}
	return fgaSrv, storeID, modelID
}

func TestEnsureStoreAndModel_NilArgs(t *testing.T) {
	if _, err := NewOpenFGAServer(nil); err == nil {
		t.Fatal("expected error when pool is nil in NewOpenFGAServer")
	}
	if _, _, err := EnsureStoreAndModel(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error when pool is nil in EnsureStoreAndModel")
	}
}

func TestEnsureStoreAndModel_InitializeAndCheck(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()

	fgaSrv, storeID, modelID := newTestAuthz(t, ctx, pool)

	if storeID == "" {
		t.Fatal("expected non-empty storeID")
	}
	if modelID == "" {
		t.Fatal("expected non-empty modelID")
	}

	// Write relationship tuples inside a transaction and verify authorization checks against the model.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin failed: %v", err)
	}
	_, err = fgaSrv.Write(ContextWithTx(ctx, tx), &openfgav1.WriteRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Writes: &openfgav1.WriteRequestWrites{
			TupleKeys: []*openfgav1.TupleKey{
				{
					User:     "user:alice",
					Relation: "owner",
					Object:   "global:root",
				},
				{
					User:     "global:root",
					Relation: "parent_global",
					Object:   "atespace:space-1",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Write tuples failed: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}

	checkResp, err := fgaSrv.Check(ctx, &openfgav1.CheckRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		TupleKey: &openfgav1.CheckRequestTupleKey{
			User:     "user:alice",
			Relation: "can_update_access_policy",
			Object:   "atespace:space-1",
		},
	})
	if err != nil {
		t.Fatalf("Check alice can_update_access_policy failed: %v", err)
	}
	if !checkResp.GetAllowed() {
		t.Errorf("expected alice to be allowed can_update_access_policy on atespace:space-1 via global owner inheritance")
	}

	checkBob, err := fgaSrv.Check(ctx, &openfgav1.CheckRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		TupleKey: &openfgav1.CheckRequestTupleKey{
			User:     "user:bob",
			Relation: "can_update_access_policy",
			Object:   "atespace:space-1",
		},
	})
	if err != nil {
		t.Fatalf("Check bob can_update_access_policy failed: %v", err)
	}
	if checkBob.GetAllowed() {
		t.Errorf("expected bob to be denied can_update_access_policy on atespace:space-1")
	}

	// Verify idempotent re-initialization on the same shared pool reuses the existing store and model.
	_, storeID2, modelID2 := newTestAuthz(t, ctx, pool)

	if storeID2 != storeID {
		t.Errorf("expected same storeID %q on re-init, got %q", storeID, storeID2)
	}
	if modelID2 != modelID {
		t.Errorf("expected same modelID %q on re-init, got %q", modelID, modelID2)
	}
}

func TestTransactionalDatastore_RollbackAndCommit(t *testing.T) {
	ctx := context.Background()
	pool := startPostgres(t)

	fgaSrv, storeID, modelID := newTestAuthz(t, ctx, pool)

	// Calling Write or Read (ReadPage) without an active pgx.Tx in ctx must fail loudly.
	if _, err := fgaSrv.Write(ctx, &openfgav1.WriteRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Writes: &openfgav1.WriteRequestWrites{
			TupleKeys: []*openfgav1.TupleKey{
				{User: "user:bob", Relation: "editor", Object: "atespace:team-tx"},
			},
		},
	}); err == nil {
		t.Fatal("expected fgaSrv.Write without ContextWithTx to fail, got nil")
	}
	if _, err := fgaSrv.Read(ctx, &openfgav1.ReadRequest{
		StoreId:  storeID,
		TupleKey: &openfgav1.ReadRequestTupleKey{Object: "atespace:team-tx"},
	}); err == nil {
		t.Fatal("expected fgaSrv.Read without ContextWithTx to fail, got nil")
	}

	writeTuple := func(c context.Context) {
		t.Helper()
		_, err := fgaSrv.Write(c, &openfgav1.WriteRequest{
			StoreId:              storeID,
			AuthorizationModelId: modelID,
			Writes: &openfgav1.WriteRequestWrites{
				TupleKeys: []*openfgav1.TupleKey{
					{
						User:     "user:bob",
						Relation: "editor",
						Object:   "atespace:team-tx",
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("fgaSrv.Write failed: %v", err)
		}
	}

	checkAllowed := func() bool {
		t.Helper()
		resp, err := fgaSrv.Check(ctx, &openfgav1.CheckRequest{
			StoreId:              storeID,
			AuthorizationModelId: modelID,
			TupleKey: &openfgav1.CheckRequestTupleKey{
				User:     "user:bob",
				Relation: "can_get",
				Object:   "atespace:team-tx",
			},
		})
		if err != nil {
			t.Fatalf("fgaSrv.Check failed: %v", err)
		}
		return resp.GetAllowed()
	}

	atespaceExists := func() bool {
		t.Helper()
		var exists bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM atespaces WHERE name = 'team-tx')").Scan(&exists); err != nil {
			t.Fatalf("checking atespaces row failed: %v", err)
		}
		return exists
	}

	// Write both a Substrate atespaces row and an OpenFGA tuple inside a transaction
	// that rolls back -> neither the atespaces row nor the tuple may persist.
	txRollback, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin failed: %v", err)
	}
	if _, err := txRollback.Exec(ctx, "INSERT INTO atespaces (name, uid, version, proto) VALUES ('team-tx', 'uid-1', 1, $1)", []byte{}); err != nil {
		t.Fatalf("txRollback insert atespaces failed: %v", err)
	}
	writeTuple(ContextWithTx(ctx, txRollback))
	if err := txRollback.Rollback(ctx); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if atespaceExists() {
		t.Fatalf("expected atespaces row 'team-tx' to be rolled back")
	}
	if checkAllowed() {
		t.Fatalf("expected bob denied after rolled-back write")
	}

	// Write both the Substrate atespaces row and the OpenFGA tuple in a committed
	// transaction -> both persist atomically.
	txCommit, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin failed: %v", err)
	}
	if _, err := txCommit.Exec(ctx, "INSERT INTO atespaces (name, uid, version, proto) VALUES ('team-tx', 'uid-1', 1, $1)", []byte{}); err != nil {
		t.Fatalf("txCommit insert atespaces failed: %v", err)
	}
	writeTuple(ContextWithTx(ctx, txCommit))
	if err := txCommit.Commit(ctx); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if !atespaceExists() {
		t.Fatalf("expected atespaces row 'team-tx' to persist after commit")
	}
	if !checkAllowed() {
		t.Fatalf("expected bob allowed after committed write")
	}

	// Closing fgaServer must not close the shared pool.
	fgaSrv2, err := NewOpenFGAServer(pool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer failed: %v", err)
	}
	fgaSrv2.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("expected shared pool to remain open after fgaServer.Close(), got %v", err)
	}

	// Verify fgaServer.Read and fgaServer.Write inside ContextWithTx do not check out
	// a second connection from a pool with MaxConns=1 (preventing pool starvation deadlock).
	singleConnCfg := pool.Config()
	singleConnCfg.MaxConns = 1
	singleConnCfg.MinConns = 0
	singlePool, err := pgxpool.NewWithConfig(ctx, singleConnCfg)
	if err != nil {
		t.Fatalf("creating single-conn pool: %v", err)
	}
	t.Cleanup(singlePool.Close)

	singleFGASrv, err := NewOpenFGAServer(singlePool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer(singlePool) failed: %v", err)
	}
	t.Cleanup(singleFGASrv.Close)

	txCtxTimeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	singleTx, err := singlePool.Begin(txCtxTimeout)
	if err != nil {
		t.Fatalf("singlePool.Begin failed: %v", err)
	}
	txCtx := ContextWithTx(txCtxTimeout, singleTx)

	readResp, err := singleFGASrv.Read(txCtx, &openfgav1.ReadRequest{
		StoreId:  storeID,
		TupleKey: &openfgav1.ReadRequestTupleKey{Object: "atespace:team-tx"},
	})
	if err != nil || len(readResp.GetTuples()) != 1 {
		t.Fatalf("singleFGASrv.Read on single-connection pool failed: resp=%+v, err=%v", readResp, err)
	}

	_, err = singleFGASrv.Write(txCtx, &openfgav1.WriteRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Deletes: &openfgav1.WriteRequestDeletes{
			TupleKeys: []*openfgav1.TupleKeyWithoutCondition{
				{User: "user:bob", Relation: "editor", Object: "atespace:team-tx"},
			},
		},
	})
	if err != nil {
		t.Fatalf("singleFGASrv.Write delete on single-connection pool failed: %v", err)
	}
	if err := singleTx.Commit(txCtxTimeout); err != nil {
		t.Fatalf("singleTx.Commit failed: %v", err)
	}
	if checkAllowed() {
		t.Fatalf("expected bob denied after committed delete on single-connection pool")
	}
}

func writeTestTuple(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pm *PolicyManager, user, relation, object string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin failed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := pm.fgaServer.Write(ContextWithTx(ctx, tx), &openfgav1.WriteRequest{
		StoreId:              pm.storeID,
		AuthorizationModelId: pm.modelID,
		Writes: &openfgav1.WriteRequestWrites{
			TupleKeys: []*openfgav1.TupleKey{
				{
					User:     formatUser(user),
					Relation: relation,
					Object:   object,
				},
			},
			OnDuplicate: "ignore",
		},
	}); err != nil {
		t.Fatalf("writeTestTuple(%s, %s, %s) failed: %v", user, relation, object, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}
}

func TestAuthorizerAndPolicyManager_RuntimeChecks(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()

	fgaSrv, err := NewOpenFGAServer(pool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer failed: %v", err)
	}
	t.Cleanup(fgaSrv.Close)

	authorizer, policyManager, err := New(ctx, pool, fgaSrv, nil, testSystemPrincipals())
	if err != nil {
		t.Fatalf("authz.New failed: %v", err)
	}

	// 1. Seed global owners (including a Kubernetes ServiceAccount ID with colons).
	writeTestTuple(t, ctx, pool, policyManager, "alice", "owner", GlobalRootObject)
	writeTestTuple(t, ctx, pool, policyManager, "system:serviceaccount:default:default", "owner", GlobalRootObject)

	// 1b. A nil Authorizer fails closed with codes.Internal unless explicitly bypassed.
	var nilAuthorizer *Authorizer
	if err := nilAuthorizer.Check(ctx, RelationCanCreateAtespace, GlobalRootObject); apierror.Code(err) != codes.Internal {
		t.Errorf("expected Internal for nil Authorizer, got %v", err)
	}
	if err := nilAuthorizer.Check(WithBypass(ctx), RelationCanCreateAtespace, GlobalRootObject); err != nil {
		t.Errorf("expected bypass context on nil Authorizer to succeed, got %v", err)
	}

	// 2. Unauthenticated request (no PrincipalInfo) fails with Unauthenticated unless bypassed.
	if err := authorizer.Check(ctx, RelationCanCreateAtespace, GlobalRootObject); apierror.Code(err) != codes.Unauthenticated {
		t.Errorf("expected Unauthenticated for empty context, got %v", err)
	}
	if err := authorizer.Check(WithBypass(ctx), RelationCanCreateAtespace, GlobalRootObject); err != nil {
		t.Errorf("expected bypass context to succeed, got %v", err)
	}

	aliceCtx := principal.InjectContext(ctx, principal.PrincipalInfo{ID: "alice", Kind: principal.KindJWT})
	saCtx := principal.InjectContext(ctx, principal.PrincipalInfo{ID: "system:serviceaccount:default:default", Kind: principal.KindJWT})
	bobCtx := principal.InjectContext(ctx, principal.PrincipalInfo{ID: "bob", Kind: principal.KindJWT})

	// 3. Alice and SA (global owners) can create and list atespaces; Bob cannot.
	for _, c := range []context.Context{aliceCtx, saCtx} {
		if err := authorizer.Check(c, RelationCanCreateAtespace, GlobalRootObject); err != nil {
			t.Errorf("expected global owner to be allowed can_create_atespace, got %v", err)
		}
		if err := authorizer.Check(c, RelationCanListAtespaces, GlobalRootObject); err != nil {
			t.Errorf("expected global owner to be allowed can_list_atespaces, got %v", err)
		}
	}
	if err := authorizer.Check(bobCtx, RelationCanCreateAtespace, GlobalRootObject); apierror.Code(err) != codes.PermissionDenied {
		t.Errorf("expected bob to be denied can_create_atespace, got %v", err)
	}
	if err := authorizer.Check(bobCtx, RelationCanListAtespaces, GlobalRootObject); apierror.Code(err) != codes.PermissionDenied {
		t.Errorf("expected bob to be denied can_list_atespaces, got %v", err)
	}

	// 4. ContextualTuples links parent_global dynamically at Check time:
	// - Global owner (alice) inherits can_get, can_delete, can_create_actor on atespace:team-x.
	// - Unprivileged user (bob) is denied on all of them.
	for _, rel := range []string{RelationCanGet, RelationCanDelete, "can_create_actor"} {
		if err := authorizer.Check(aliceCtx, rel, AtespaceObject("team-x")); err != nil {
			t.Errorf("expected global owner alice allowed %s on team-x via contextual tuples, got %v", rel, err)
		}
		if err := authorizer.Check(bobCtx, rel, AtespaceObject("team-x")); apierror.Code(err) != codes.PermissionDenied {
			t.Errorf("expected bob denied %s on team-x, got %v", rel, err)
		}
	}

	// 5. Grant bob direct editor access on atespace:team-x.
	writeTestTuple(t, ctx, pool, policyManager, "bob", "editor", AtespaceObject("team-x"))
	if err := authorizer.Check(bobCtx, RelationCanGet, AtespaceObject("team-x")); err != nil {
		t.Errorf("expected bob allowed can_get on team-x, got %v", err)
	}

	// 6. PolicyManager.DeleteAtespacePolicies requires a transaction, and
	// removes all tuples on team-x when committed.
	if err := policyManager.DeleteAtespacePolicies(ctx, nil, "team-x"); !errors.Is(err, ErrNilTransaction) {
		t.Fatalf("DeleteAtespacePolicies with nil tx = %v, want ErrNilTransaction", err)
	}
	txDel, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin failed: %v", err)
	}
	if err := policyManager.DeleteAtespacePolicies(ctx, txDel, "team-x"); err != nil {
		t.Fatalf("DeleteAtespacePolicies failed: %v", err)
	}
	if err := txDel.Commit(ctx); err != nil {
		t.Fatalf("txDel.Commit failed: %v", err)
	}
	if err := authorizer.Check(bobCtx, RelationCanGet, AtespaceObject("team-x")); apierror.Code(err) != codes.PermissionDenied {
		t.Errorf("expected bob's direct tuple removed after DeleteAtespacePolicies, got %v", err)
	}

	// 7. Context cancellation and deadline expiry propagate as Canceled and
	// DeadlineExceeded, while OpenFGA model/tuple validation failures reach the
	// caller as Internal.
	canceledCtx, cancel := context.WithCancel(aliceCtx)
	cancel()
	if err := authorizer.Check(canceledCtx, RelationCanGet, AtespaceObject("team-x")); apierror.Code(err) != codes.Canceled {
		t.Errorf("expected Canceled for canceled context, got %v (%v)", apierror.Code(err), err)
	}
	expiredCtx, cancelDeadline := context.WithDeadline(aliceCtx, time.Now().Add(-time.Second))
	defer cancelDeadline()
	if err := authorizer.Check(expiredCtx, RelationCanGet, AtespaceObject("team-x")); apierror.Code(err) != codes.DeadlineExceeded {
		t.Errorf("expected DeadlineExceeded for expired context, got %v (%v)", apierror.Code(err), err)
	}
	if err := authorizer.Check(aliceCtx, "unknown_relation", GlobalRootObject); apierror.Code(err) != codes.Internal {
		t.Errorf("expected Internal for unknown relation, got %v (%v)", apierror.Code(err), err)
	}
}

func TestFormatUser_NoCollision(t *testing.T) {
	u1 := formatUser("alice")
	u2 := formatUser("user:alice")
	if u1 == u2 {
		t.Fatalf("formatUser(\"alice\") and formatUser(\"user:alice\") collided on %q", u1)
	}
}

func TestAtespacedObjects_NoCollision(t *testing.T) {
	// '/' separates the atespace from the name, so a '/' inside either must
	// not produce another resource's ID.
	for _, format := range []func(atespace, name string) string{ActorObject, ActorTemplateObject} {
		if o1, o2 := format("a/b", "c"), format("a", "b/c"); o1 == o2 {
			t.Errorf("(%q, %q) and (%q, %q) collided on %q", "a/b", "c", "a", "b/c", o1)
		}
	}
	if o1, o2 := ActorObject("a", "b"), ActorTemplateObject("a", "b"); o1 == o2 {
		t.Errorf("ActorObject and ActorTemplateObject collided on %q", o1)
	}
}

type sqlQueryCounter struct {
	count atomic.Int64
}

func (q *sqlQueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.count.Add(1)
	return ctx
}

func (q *sqlQueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestScopeCheckCache_HitInvalidationExpiryAndIsolation(t *testing.T) {
	basePool := startPostgres(t)
	ctx := context.Background()

	if _, _, err := NewOpenFGAServerWithCache(basePool, -time.Second); err == nil {
		t.Fatal("expected error for negative cache TTL")
	}

	counter := &sqlQueryCounter{}
	tracedCfg := basePool.Config()
	tracedCfg.ConnConfig.Tracer = counter
	tracedPool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
	if err != nil {
		t.Fatalf("creating traced pool: %v", err)
	}
	t.Cleanup(tracedPool.Close)

	// Replica 1 with a long 1h TTL to verify deterministic local invalidation
	// and zero-SQL scope cache hits across distinct actor names.
	fgaSrv1, cache1, err := NewOpenFGAServerWithCache(tracedPool, time.Hour)
	if err != nil {
		t.Fatalf("NewOpenFGAServerWithCache(1h) failed: %v", err)
	}
	t.Cleanup(fgaSrv1.Close)
	auth1, pm1, err := New(ctx, tracedPool, fgaSrv1, nil, testSystemPrincipals(), WithCheckCache(cache1))
	if err != nil {
		t.Fatalf("authz.New(1) failed: %v", err)
	}

	writeTestTuple(t, ctx, basePool, pm1, "alice", RoleEditor, AtespaceObject("team-cache"))
	pm1.InvalidateCache()

	aliceCtx := principal.InjectContext(ctx, principal.PrincipalInfo{ID: "alice", Kind: principal.KindJWT})
	bobCtx := principal.InjectContext(ctx, principal.PrincipalInfo{ID: "bob", Kind: principal.KindJWT})

	// Warm scope cache on actor-0.
	if err := auth1.Check(aliceCtx, RelationCanUpdate, ActorObject("team-cache", "actor-0")); err != nil {
		t.Fatalf("initial Check(actor-0) failed: %v", err)
	}
	// Let OpenFGA's short-circuited Union branch goroutines from actor-0 unwind
	// before zeroing the pool-wide SQL counter.
	for settleDeadline := time.Now().Add(time.Second); tracedPool.Stat().AcquiredConns() > 0 && time.Now().Before(settleDeadline); {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)

	// Checks across 50 distinct new actor names in team-cache must be served
	// entirely from the scope cache with zero PostgreSQL queries.
	counter.count.Store(0)
	for i := 1; i <= 50; i++ {
		if err := auth1.Check(aliceCtx, RelationCanUpdate, ActorObject("team-cache", fmt.Sprintf("actor-%d", i))); err != nil {
			t.Fatalf("cached Check(actor-%d) failed: %v", i, err)
		}
	}
	if got := counter.count.Load(); got != 0 {
		t.Errorf("50 cached distinct-actor Checks executed %d SQL queries, want 0", got)
	}

	// A canceled or expired context must still fail closed with Canceled/DeadlineExceeded even on a warm hit.
	canceledCtx, cancel := context.WithCancel(aliceCtx)
	cancel()
	if err := auth1.Check(canceledCtx, RelationCanUpdate, ActorObject("team-cache", "actor-1")); apierror.Code(err) != codes.Canceled {
		t.Errorf("canceled context on warm cache = %v, want Canceled", err)
	}
	expiredCtx, cancelDeadline := context.WithDeadline(aliceCtx, time.Now().Add(-time.Second))
	defer cancelDeadline()
	if err := auth1.Check(expiredCtx, RelationCanUpdate, ActorObject("team-cache", "actor-1")); apierror.Code(err) != codes.DeadlineExceeded {
		t.Errorf("expired context on warm cache = %v, want DeadlineExceeded", err)
	}

	// Direct per-actor tuple must NEVER be promoted to an atespace-wide cached allow.
	writeTestTuple(t, ctx, basePool, pm1, "bob", RelationCanResume, ActorObject("team-cache", "only-bob"))
	pm1.InvalidateCache()
	if err := auth1.Check(bobCtx, RelationCanResume, ActorObject("team-cache", "only-bob")); err != nil {
		t.Fatalf("expected bob allowed on direct actor tuple only-bob, got %v", err)
	}
	if err := auth1.Check(bobCtx, RelationCanResume, ActorObject("team-cache", "actor-2")); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("direct actor tuple leaked to sibling actor-2: got %v, want PermissionDenied", err)
	}

	// Peer replica 2 with a 60ms TTL (split 30ms iterator + 30ms scope) warms
	// its cache before revocation on replica 1.
	fgaSrv2, cache2, err := NewOpenFGAServerWithCache(basePool, 60*time.Millisecond)
	if err != nil {
		t.Fatalf("NewOpenFGAServerWithCache(60ms) failed: %v", err)
	}
	t.Cleanup(fgaSrv2.Close)
	auth2, _, err := New(ctx, basePool, fgaSrv2, nil, testSystemPrincipals(), WithCheckCache(cache2))
	if err != nil {
		t.Fatalf("authz.New(2) failed: %v", err)
	}
	if err := auth2.Check(aliceCtx, RelationCanUpdate, ActorObject("team-cache", "actor-99")); err != nil {
		t.Fatalf("peer replica initial Check failed: %v", err)
	}

	// Revoke alice's atespace policy on replica 1: replica 1 must deny immediately
	// despite its 1h TTL, and replica 2 must deny once its single 60ms TTL expires.
	tx, err := basePool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin revoke tx failed: %v", err)
	}
	if err := pm1.DeleteAtespacePolicies(ctx, tx, "team-cache"); err != nil {
		t.Fatalf("DeleteAtespacePolicies failed: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit revoke tx failed: %v", err)
	}
	pm1.InvalidateCache()

	if err := auth1.Check(aliceCtx, RelationCanUpdate, ActorObject("team-cache", "actor-1")); apierror.Code(err) != codes.PermissionDenied {
		t.Errorf("writing replica 1 served stale allow after revocation: got %v, want PermissionDenied", err)
	}

	time.Sleep(100 * time.Millisecond)
	if err := auth2.Check(aliceCtx, RelationCanUpdate, ActorObject("team-cache", "actor-99")); apierror.Code(err) != codes.PermissionDenied {
		t.Errorf("peer replica 2 served stale allow past 1x TTL: got %v, want PermissionDenied", err)
	}
}
