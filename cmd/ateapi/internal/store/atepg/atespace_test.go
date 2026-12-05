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

package atepg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
)

// setupPersistenceWithoutAtespaceFKs returns a Persistence backed by an
// isolated schema where actors_atespace_fkey and tags_atespace_fk have been
// dropped, simulating the follow-up release schema without mutating the shared
// test schema.
func setupPersistenceWithoutAtespaceFKs(t *testing.T, schema string) *Persistence {
	t.Helper()
	ctx := t.Context()
	pool := migratedPool(t, schema)
	if _, err := pool.Exec(ctx, `
		ALTER TABLE actors DROP CONSTRAINT actors_atespace_fkey;
		ALTER TABLE tags DROP CONSTRAINT tags_atespace_fk;`); err != nil {
		t.Fatalf("dropping atespace foreign keys in %q: %v", schema, err)
	}
	p, err := NewPersistence(ctx, pool)
	if err != nil {
		t.Fatalf("NewPersistence(%q) failed: %v", schema, err)
	}
	t.Cleanup(p.Close)
	setTestPolicyManager(t, p)
	return p
}

// TestAtespaceForeignKeysRetainedForRollout verifies that this release keeps
// actors_atespace_fkey, tags_atespace_fk, and worker_assignments_worker_name_fkey
// in place while landing the advisory locks and emptiness checks, preserving
// N-1 rolling-upgrade and rollback safety per postgresql-schema-evolution.md.
func TestAtespaceForeignKeysRetainedForRollout(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()

	var present int
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint
		WHERE connamespace = current_schema()::regnamespace
		  AND conname IN ('actors_atespace_fkey', 'tags_atespace_fk', 'worker_assignments_worker_name_fkey')`).Scan(&present); err != nil {
		t.Fatalf("querying pg_constraint failed: %v", err)
	}
	if present != 3 {
		t.Fatalf("expected all 3 foreign keys to remain in place, found %d", present)
	}
}

// TestAtespaceAdvisoryLocks_WithoutForeignKeys exercises the advisory-lock,
// single-batch EXISTS insert, and DeleteAtespace emptiness-check paths in an
// isolated schema with actors_atespace_fkey and tags_atespace_fk dropped.
func TestAtespaceAdvisoryLocks_WithoutForeignKeys(t *testing.T) {
	s := setupPersistenceWithoutAtespaceFKs(t, "atespace-no-fk")
	ctx := t.Context()

	t.Run("no atespace row locks on create", func(t *testing.T) {
		createTestAtespace(t, s, "hot-ns")

		// Hold FOR UPDATE on the atespaces row in a separate transaction. With
		// actors_atespace_fkey and tags_atespace_fk dropped, CreateActor and
		// CreateTag must not block on the parent row lock.
		holder, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin holder failed: %v", err)
		}
		defer holder.Rollback(ctx) //nolint:errcheck // cleaned up on exit
		var locked string
		if err := holder.QueryRow(ctx, `SELECT name FROM atespaces WHERE name = 'hot-ns' FOR UPDATE`).Scan(&locked); err != nil {
			t.Fatalf("locking atespaces row FOR UPDATE failed: %v", err)
		}

		createCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if _, err := s.CreateActor(createCtx, &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "hot-ns", Name: "a1"},
			Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		}); err != nil {
			t.Fatalf("CreateActor blocked or failed while atespaces row was locked FOR UPDATE: %v", err)
		}
		if _, err := s.CreateTag(createCtx, &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{Atespace: "hot-ns", Name: "t1"},
		}); err != nil {
			t.Fatalf("CreateTag blocked or failed while atespaces row was locked FOR UPDATE: %v", err)
		}
	})

	t.Run("missing atespace rejected", func(t *testing.T) {
		if _, err := s.CreateActor(ctx, &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "missing-ns", Name: "a1"},
			Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		}); !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("CreateActor(missing-ns) err = %v, want ErrFailedPrecondition", err)
		}
		if _, err := s.CreateTag(ctx, &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{Atespace: "missing-ns", Name: "t1"},
		}); !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("CreateTag(missing-ns) err = %v, want ErrFailedPrecondition", err)
		}
	})

	t.Run("non-empty atespace rejected and rolled back", func(t *testing.T) {
		createTestAtespace(t, s, "nonempty-ns")
		actor, err := s.CreateActor(ctx, &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "nonempty-ns", Name: "a1"},
			Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		})
		if err != nil {
			t.Fatalf("CreateActor failed: %v", err)
		}
		if _, err := s.DeleteAtespace(ctx, "nonempty-ns", store.Precondition{}); !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("DeleteAtespace with actor err = %v, want ErrFailedPrecondition", err)
		}
		if _, err := s.GetAtespace(ctx, "nonempty-ns"); err != nil {
			t.Fatalf("atespace missing after rejected delete with actor: %v", err)
		}
		if _, err := s.DeleteActor(ctx, resources.ActorRef{Atespace: "nonempty-ns", Name: "a1"}, store.PreconditionFrom(actor)); err != nil {
			t.Fatalf("DeleteActor failed: %v", err)
		}

		tag, err := s.CreateTag(ctx, &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{Atespace: "nonempty-ns", Name: "t1"},
		})
		if err != nil {
			t.Fatalf("CreateTag failed: %v", err)
		}
		if _, err := s.DeleteAtespace(ctx, "nonempty-ns", store.Precondition{}); !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("DeleteAtespace with tag err = %v, want ErrFailedPrecondition", err)
		}
		if _, err := s.GetAtespace(ctx, "nonempty-ns"); err != nil {
			t.Fatalf("atespace missing after rejected delete with tag: %v", err)
		}
		if _, err := s.DeleteTag(ctx, resources.TagRef{Atespace: "nonempty-ns", Name: "t1"}, store.PreconditionFrom(tag)); err != nil {
			t.Fatalf("DeleteTag failed: %v", err)
		}

		if _, err := s.DeleteAtespace(ctx, "nonempty-ns", store.Precondition{}); err != nil {
			t.Fatalf("DeleteAtespace on empty atespace failed: %v", err)
		}
	})

	t.Run("batch implicit tx waits for exclusive lock and sees committed delete", func(t *testing.T) {
		createTestAtespace(t, s, "wait-ns")

		holder, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin holder failed: %v", err)
		}
		defer holder.Rollback(ctx) //nolint:errcheck // no-op once committed

		if _, err := holder.Exec(ctx, atespaceExclusiveLockSQL,
			atespaceLockNamespacePrefix, "wait-ns", atespaceLockStripes); err != nil {
			t.Fatalf("acquiring exclusive advisory locks failed: %v", err)
		}
		if _, err := holder.Exec(ctx, `DELETE FROM atespaces WHERE name = 'wait-ns'`); err != nil {
			t.Fatalf("deleting atespace in holder tx failed: %v", err)
		}

		actorErr := make(chan error, 1)
		tagErr := make(chan error, 1)
		go func() {
			_, err := s.CreateActor(ctx, &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: "wait-ns", Name: "a1"},
				Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			})
			actorErr <- err
		}()
		go func() {
			_, err := s.CreateTag(ctx, &ateapi.Tag{
				Metadata: &ateapi.ResourceMetadata{Atespace: "wait-ns", Name: "t1"},
			})
			tagErr <- err
		}()

		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case err := <-actorErr:
				t.Fatalf("CreateActor returned while exclusive advisory locks were held: %v", err)
			case err := <-tagErr:
				t.Fatalf("CreateTag returned while exclusive advisory locks were held: %v", err)
			default:
			}

			var waiters int
			if err := holder.QueryRow(ctx, `
				SELECT count(*)
				FROM pg_locks
				WHERE locktype = 'advisory'
				  AND NOT granted
				  AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`).Scan(&waiters); err != nil {
				t.Fatalf("querying pg_locks failed: %v", err)
			}
			if waiters == 2 {
				break
			}

			select {
			case err := <-actorErr:
				t.Fatalf("CreateActor returned while exclusive advisory locks were held: %v", err)
			case err := <-tagErr:
				t.Fatalf("CreateTag returned while exclusive advisory locks were held: %v", err)
			case <-deadline.C:
				t.Fatalf("timed out waiting for 2 advisory lock waiters, saw %d", waiters)
			case <-ticker.C:
			}
		}

		if err := holder.Commit(ctx); err != nil {
			t.Fatalf("Commit holder failed: %v", err)
		}

		if err := <-actorErr; !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("CreateActor after committed delete err = %v, want ErrFailedPrecondition", err)
		}
		if err := <-tagErr; !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("CreateTag after committed delete err = %v, want ErrFailedPrecondition", err)
		}

		var orphanActors, orphanTags int
		if err := s.pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM actors WHERE atespace = 'wait-ns'),
			       (SELECT count(*) FROM tags WHERE atespace = 'wait-ns')`).Scan(&orphanActors, &orphanTags); err != nil {
			t.Fatalf("counting orphans failed: %v", err)
		}
		if orphanActors != 0 || orphanTags != 0 {
			t.Fatalf("found %d orphan actors and %d orphan tags after committed delete", orphanActors, orphanTags)
		}
	})
}

// TestAtespaceAdvisoryLockSQLIncludesCurrentSchema verifies that both the
// shared and exclusive advisory-lock statements include current_schema() in the
// hashtext input so schemas sharing a database do not contend on identically
// named atespaces.
func TestAtespaceAdvisoryLockSQLIncludesCurrentSchema(t *testing.T) {
	t.Parallel()
	for name, sql := range map[string]string{
		"shared":    atespaceSharedLockSQL,
		"exclusive": atespaceExclusiveLockSQL,
	} {
		if !strings.Contains(sql, "hashtext($1 || current_schema() || ':' || $2)") {
			t.Errorf("%s advisory lock SQL missing schema-scoped hashtext input: %q", name, sql)
		}
	}
}

// TestAtespaceAdvisoryLocks_SchemaScoped verifies that advisory locks for an
// atespace in one schema do not block CreateActor, CreateTag, or DeleteAtespace
// for an identically named atespace in another schema of the same database.
func TestAtespaceAdvisoryLocks_SchemaScoped(t *testing.T) {
	schemaA := setupPersistenceWithoutAtespaceFKs(t, "atespace-lock-schema-a")
	schemaB := setupPersistenceWithoutAtespaceFKs(t, "atespace-lock-schema-b")
	ctx := t.Context()

	const sharedAtespace = "shared-ns"
	createTestAtespace(t, schemaA, sharedAtespace)
	createTestAtespace(t, schemaB, sharedAtespace)

	// Hold all exclusive advisory lock stripes for shared-ns in schema A,
	// simulating an in-progress DeleteAtespace in schema A.
	holderA, err := schemaA.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin holderA failed: %v", err)
	}
	defer holderA.Rollback(ctx) //nolint:errcheck // cleaned up on exit
	if _, err := holderA.Exec(ctx, atespaceExclusiveLockSQL,
		atespaceLockNamespacePrefix, sharedAtespace, atespaceLockStripes); err != nil {
		t.Fatalf("acquiring exclusive advisory locks in schema A failed: %v", err)
	}

	// Operations on the same atespace name in schema B must not contend with
	// schema A's advisory locks.
	opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	actor, err := schemaB.CreateActor(opCtx, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: sharedAtespace, Name: "a1"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	if err != nil {
		t.Fatalf("schema B CreateActor blocked or failed while schema A held exclusive lock: %v", err)
	}
	tag, err := schemaB.CreateTag(opCtx, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: sharedAtespace, Name: "t1"},
	})
	if err != nil {
		t.Fatalf("schema B CreateTag blocked or failed while schema A held exclusive lock: %v", err)
	}
	if _, err := schemaB.DeleteActor(opCtx, resources.ActorRef{Atespace: sharedAtespace, Name: "a1"}, store.PreconditionFrom(actor)); err != nil {
		t.Fatalf("schema B DeleteActor failed: %v", err)
	}
	if _, err := schemaB.DeleteTag(opCtx, resources.TagRef{Atespace: sharedAtespace, Name: "t1"}, store.PreconditionFrom(tag)); err != nil {
		t.Fatalf("schema B DeleteTag failed: %v", err)
	}
	if _, err := schemaB.DeleteAtespace(opCtx, sharedAtespace, store.Precondition{}); err != nil {
		t.Fatalf("schema B DeleteAtespace blocked or failed while schema A held exclusive lock: %v", err)
	}

	// Sanity check: schema A's own shared lock still blocks while holderA holds
	// the exclusive stripes.
	blockedCtx, blockedCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer blockedCancel()
	if _, err := schemaA.CreateActor(blockedCtx, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: sharedAtespace, Name: "a-blocked"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("schema A CreateActor err = %v, want context.DeadlineExceeded while schema A holds exclusive lock", err)
	}
}

// TestDeleteAtespace_ConcurrentCreateActorAndTagNoOrphans races concurrent
// CreateActor and CreateTag calls against DeleteAtespace behind a start barrier
// and verifies that no orphan actors or tags can survive a committed atespace
// deletion, both with the current foreign keys and with actors_atespace_fkey
// and tags_atespace_fk dropped.
func TestDeleteAtespace_ConcurrentCreateActorAndTagNoOrphans(t *testing.T) {
	t.Run("with foreign keys", func(t *testing.T) {
		runDeleteAtespaceConcurrentRace(t, setupPostgresPersistence(t))
	})
	t.Run("without atespace foreign keys", func(t *testing.T) {
		runDeleteAtespaceConcurrentRace(t, setupPersistenceWithoutAtespaceFKs(t, "atespace-race-no-fk"))
	})
}

func runDeleteAtespaceConcurrentRace(t *testing.T, s *Persistence) {
	t.Helper()
	ctx := t.Context()

	for iter := range 100 {
		ns := fmt.Sprintf("race-ns-%d", iter)
		if _, err := s.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: ns}}); err != nil {
			t.Fatalf("iter %d CreateAtespace failed: %v", iter, err)
		}

		const creators = 8
		start := make(chan struct{})
		var ready, done sync.WaitGroup
		var delErr error

		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, delErr = s.DeleteAtespace(ctx, ns, store.Precondition{})
		}()

		createErrs := make([]error, creators)
		for g := range creators {
			ready.Add(1)
			done.Add(1)
			go func(g int) {
				defer done.Done()
				ready.Done()
				<-start
				if g%2 == 0 {
					_, createErrs[g] = s.CreateActor(ctx, &ateapi.Actor{
						Metadata: &ateapi.ResourceMetadata{Atespace: ns, Name: fmt.Sprintf("a-%d", g)},
						Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
					})
				} else {
					_, createErrs[g] = s.CreateTag(ctx, &ateapi.Tag{
						Metadata: &ateapi.ResourceMetadata{Atespace: ns, Name: fmt.Sprintf("t-%d", g)},
					})
				}
			}(g)
		}

		ready.Wait()
		close(start)
		done.Wait()

		for g, err := range createErrs {
			if err != nil && !errors.Is(err, store.ErrFailedPrecondition) {
				t.Fatalf("iter %d creator %d returned unexpected error: %v", iter, g, err)
			}
		}

		switch {
		case delErr == nil:
			var orphanActors, orphanTags int
			if err := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM actors WHERE atespace = $1), (SELECT count(*) FROM tags WHERE atespace = $1)`, ns).Scan(&orphanActors, &orphanTags); err != nil {
				t.Fatalf("iter %d counting orphans failed: %v", iter, err)
			}
			if orphanActors != 0 || orphanTags != 0 {
				t.Fatalf("iter %d DeleteAtespace succeeded but left %d orphan actors and %d orphan tags", iter, orphanActors, orphanTags)
			}
		case errors.Is(delErr, store.ErrFailedPrecondition):
			if _, err := s.GetAtespace(ctx, ns); err != nil {
				t.Fatalf("iter %d DeleteAtespace returned ErrFailedPrecondition, but GetAtespace failed: %v", iter, err)
			}
		default:
			t.Fatalf("iter %d DeleteAtespace returned unexpected error: %v", iter, delErr)
		}
	}
}
