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
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

// countLeases returns how many lease rows exist for key.
func countLeases(t *testing.T, s *Persistence, key string) int {
	t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM leases WHERE key = $1`, key).Scan(&n); err != nil {
		t.Fatalf("counting leases for %q: %v", key, err)
	}
	return n
}

// waitForLeaseLock waits until PostgreSQL reports the blocked acquisition,
// then keeps the lock held for age according to the database's clock.
func waitForLeaseLock(t *testing.T, ctx context.Context, pool *pgxpool.Pool, blocker uint32, age time.Duration) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var blockedAt time.Time
	for {
		var blocked bool
		var now time.Time
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE $1 = ANY(pg_blocking_pids(pid))), clock_timestamp()`, blocker).Scan(&blocked, &now); err != nil {
			t.Fatalf("waiting for lease row lock: %v", err)
		}
		if blocked {
			if blockedAt.IsZero() {
				blockedAt = now
			}
			if now.Sub(blockedAt) >= age {
				return
			}
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for lease row lock: %v", ctx.Err())
		}
	}
}

func TestAcquireLease_AfterLockWait(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "expired row"
		if rollback {
			name = "rolled back insert"
		}
		t.Run(name, func(t *testing.T) {
			s := setupPostgresPersistence(t)
			s.leaseTTL = time.Second
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const key = "blocked-lease"
			if !rollback {
				if _, err := s.pool.Exec(ctx, `INSERT INTO leases (key, token, expires_at)
					VALUES ($1, 'old', clock_timestamp() - interval '1 minute')`, key); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background()) //nolint:errcheck // no-op once finished
			if rollback {
				_, err = tx.Exec(ctx, `INSERT INTO leases (key, token, expires_at)
					VALUES ($1, 'uncommitted', clock_timestamp() + interval '1 hour')`, key)
			} else {
				_, err = tx.Exec(ctx, `SELECT key FROM leases WHERE key = $1 FOR UPDATE`, key)
			}
			if err != nil {
				t.Fatal(err)
			}
			type result struct {
				lease *store.Lease
				err   error
			}
			done := make(chan result, 1)
			go func() {
				lease, err := s.AcquireLease(ctx, key)
				done <- result{lease, err}
			}()
			var received bool
			defer func() {
				cancel()
				if !received {
					if r := <-done; r.lease != nil {
						r.lease.Close()
					}
				}
			}()
			waitForLeaseLock(t, ctx, s.pool, tx.Conn().PgConn().PID(), s.leaseTTL)
			if rollback {
				err = tx.Rollback(ctx)
			} else {
				err = tx.Commit(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			r := <-done
			received = true
			if r.err != nil {
				t.Fatalf("AcquireLease after row lock: %v", r.err)
			}
			defer r.lease.Close()
			var valid bool
			if err := s.pool.QueryRow(ctx, `SELECT expires_at > clock_timestamp() FROM leases WHERE key = $1`, key).Scan(&valid); err != nil {
				t.Fatal(err)
			}
			if !valid {
				t.Error("AcquireLease returned an expired lease")
			}
			other, err := s.AcquireLease(ctx, key)
			if other != nil {
				defer other.Close()
			}
			if !errors.Is(err, store.ErrLeaseConflict) {
				t.Errorf("second AcquireLease = %v, want ErrLeaseConflict (first context: %v)", err, r.lease.Context().Err())
			}
		})
	}
}

func TestAcquireLease_CancelledLockWait(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const key = "cancelled-lease"
	if _, err := s.pool.Exec(ctx, `INSERT INTO leases (key, token, expires_at)
		VALUES ($1, 'old', clock_timestamp() - interval '1 minute')`, key); err != nil {
		t.Fatal(err)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background()) //nolint:errcheck // no-op once finished
	if _, err := tx.Exec(ctx, `SELECT key FROM leases WHERE key = $1 FOR UPDATE`, key); err != nil {
		t.Fatal(err)
	}
	acquireCtx, cancelAcquire := context.WithCancel(ctx)
	defer cancelAcquire()
	done := make(chan error, 1)
	go func() {
		lease, err := s.AcquireLease(acquireCtx, key)
		if lease != nil {
			lease.Close()
		}
		done <- err
	}()
	waitForLeaseLock(t, ctx, s.pool, tx.Conn().PgConn().PID(), 0)
	cancelAcquire()
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled AcquireLease = %v, want context.Canceled", err)
	}
	lease, err := s.AcquireLease(ctx, key)
	if err != nil {
		t.Fatalf("AcquireLease after cancellation: %v", err)
	}
	lease.Close()
}

func TestAcquireLease_SingleConnectionPool(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := s.pool.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	leaser := &Persistence{pool: pool, leaseTTL: defaultLeaseTTL}
	for range 3 {
		lease, err := leaser.AcquireLease(ctx, "single-connection")
		if err != nil {
			t.Fatal(err)
		}
		other, err := leaser.AcquireLease(ctx, "single-connection")
		if other != nil {
			other.Close()
		}
		lease.Close()
		if !errors.Is(err, store.ErrLeaseConflict) {
			t.Fatalf("competing AcquireLease = %v, want ErrLeaseConflict", err)
		}
	}
	if pool.Stat().AcquiredConns() != 0 {
		t.Errorf("connections remain acquired: %d", pool.Stat().AcquiredConns())
	}
}

func TestAcquireLease_CommitFailure(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := s.pool.Exec(ctx, `
		CREATE FUNCTION reject_lease_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'reject lease commit'; END $$;
		CREATE CONSTRAINT TRIGGER reject_lease_commit AFTER INSERT ON leases
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_lease_commit()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), `DROP TRIGGER reject_lease_commit ON leases; DROP FUNCTION reject_lease_commit()`); err != nil {
			t.Errorf("removing commit failure trigger: %v", err)
		}
	})
	lease, err := s.AcquireLease(ctx, "commit-failure")
	if lease != nil {
		lease.Close()
		t.Error("AcquireLease returned a lease after its transaction failed")
	}
	if pgErrCode(err) != "P0001" {
		t.Fatalf("AcquireLease = %v, want the deferred trigger's P0001 error", err)
	}
	if n := countLeases(t, s, "commit-failure"); n != 0 {
		t.Errorf("failed transaction left %d lease rows", n)
	}
}

// TestAcquireLease_LeavesOtherKeysExpiredRows pins the acquisition path down
// to its own key: an expired row for some other key is the maintenance
// loop's to remove, not one more DELETE on every workflow's critical path.
func TestAcquireLease_LeavesOtherKeysExpiredRows(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at) VALUES
		('expired', 'old', clock_timestamp() - interval '1 minute')`); err != nil {
		t.Fatalf("seeding leases: %v", err)
	}
	lease, err := s.AcquireLease(ctx, "new")
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	defer lease.Close()

	if got := countLeases(t, s, "expired"); got != 1 {
		t.Errorf("expired row for another key after AcquireLease: got %d, want 1 (left for cleanupExpiredLeases)", got)
	}
}

func TestCleanupExpiredLeases_RemovesOnlyExpiredRows(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at) VALUES
		('expired', 'old', clock_timestamp() - interval '1 minute'),
		('active', 'live', clock_timestamp() + interval '1 hour')`); err != nil {
		t.Fatalf("seeding leases: %v", err)
	}

	deleted, err := s.cleanupExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("cleanupExpiredLeases: %v", err)
	}
	if deleted != 1 {
		t.Errorf("deleted = %d, want 1", deleted)
	}
	if expired, active := countLeases(t, s, "expired"), countLeases(t, s, "active"); expired != 0 || active != 1 {
		t.Errorf("lease counts = expired:%d active:%d, want 0 and 1", expired, active)
	}
}

// TestCleanupExpiredLeases_DrainsAcrossBatches seeds more expired rows than
// one batch holds and checks a single pass keeps going until they are gone.
func TestCleanupExpiredLeases_DrainsAcrossBatches(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	const seeded = leaseCleanupBatch*2 + 7
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at)
		SELECT 'expired-' || i, 'old', clock_timestamp() - interval '1 minute'
		FROM generate_series(1, $1) AS i`, seeded); err != nil {
		t.Fatalf("seeding leases: %v", err)
	}

	deleted, err := s.cleanupExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("cleanupExpiredLeases: %v", err)
	}
	if deleted != seeded {
		t.Errorf("deleted = %d, want %d", deleted, seeded)
	}
	var remaining int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM leases`).Scan(&remaining); err != nil {
		t.Fatalf("counting leases: %v", err)
	}
	if remaining != 0 {
		t.Errorf("rows left after a full pass: %d, want 0", remaining)
	}
}

// TestCleanupExpiredLeases_SkipsLockedRows holds a row lock on one expired
// lease, as a concurrent acquire reclaiming it or another replica's pass
// would, and checks the pass returns without waiting on it and takes the
// row on the next pass once the lock is gone.
func TestCleanupExpiredLeases_SkipsLockedRows(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at) VALUES
		('locked', 'old', clock_timestamp() - interval '1 minute'),
		('free', 'old', clock_timestamp() - interval '1 minute')`); err != nil {
		t.Fatalf("seeding leases: %v", err)
	}
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("beginning holder transaction: %v", err)
	}
	defer holder.Rollback(ctx) //nolint:errcheck // no-op once committed
	if _, err := holder.Exec(ctx, `SELECT 1 FROM leases WHERE key = 'locked' FOR UPDATE`); err != nil {
		t.Fatalf("locking row: %v", err)
	}

	passCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	deleted, err := s.cleanupExpiredLeases(passCtx)
	if err != nil {
		t.Fatalf("cleanupExpiredLeases with a locked row: %v", err)
	}
	if deleted != 1 {
		t.Errorf("deleted with one row locked = %d, want 1", deleted)
	}
	if locked, free := countLeases(t, s, "locked"), countLeases(t, s, "free"); locked != 1 || free != 0 {
		t.Errorf("lease counts = locked:%d free:%d, want 1 and 0", locked, free)
	}

	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("releasing row lock: %v", err)
	}
	deleted, err = s.cleanupExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("cleanupExpiredLeases after unlock: %v", err)
	}
	if deleted != 1 || countLeases(t, s, "locked") != 0 {
		t.Errorf("after unlock: deleted = %d and %d rows left, want 1 and 0", deleted, countLeases(t, s, "locked"))
	}
}

func TestAcquireLease_ExpiresAfterHolderStops(t *testing.T) {
	s := setupPostgresPersistence(t)
	s.leaseTTL = 200 * time.Millisecond
	holderCtx, cancelHolder := context.WithCancel(context.Background())
	lease, err := s.AcquireLease(holderCtx, "test-lease")
	if err != nil {
		t.Fatalf("AcquireLease failed: %v", err)
	}
	cancelHolder()
	select {
	case <-lease.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("lease context was not cancelled with its holder")
	}

	// Canceling the holder stops renewal without calling Close, modeling a
	// process that disappeared and left its lease to expire.
	time.Sleep(s.leaseTTL + 500*time.Millisecond)

	newLease, err := s.AcquireLease(context.Background(), "test-lease")
	if err != nil {
		t.Fatalf("AcquireLease after lease expiration failed: %v", err)
	}
	newLease.Close()
}

// TestAcquireLease_ConcurrentTakeover races many goroutines to acquire an
// already-expired lease against the real database, and asserts exactly one
// wins -- the property the doc's conditional-upsert SQL is meant to
// guarantee under real concurrency, which a single-connection unit test
// can't exercise.
func TestAcquireLease_ConcurrentTakeover(t *testing.T) {
	s := setupPostgresPersistence(t)
	s.leaseTTL = time.Millisecond
	holderCtx, cancelHolder := context.WithCancel(context.Background())
	initial, err := s.AcquireLease(holderCtx, "contested-lease")
	if err != nil {
		t.Fatalf("seeding initial lease failed: %v", err)
	}
	cancelHolder()
	<-initial.Context().Done()
	time.Sleep(50 * time.Millisecond) // let the 1ms lease expire.
	s.leaseTTL = 10 * time.Second

	const numRacers = 20
	winners := make(chan *store.Lease, numRacers)
	var wg sync.WaitGroup
	for i := 0; i < numRacers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			lease, err := s.AcquireLease(context.Background(), "contested-lease")
			if err != nil {
				if !errors.Is(err, store.ErrLeaseConflict) {
					t.Errorf("AcquireLease racer %d failed: %v", i, err)
				}
				return
			}
			// Keep the winning lease held until every racer has attempted
			// acquisition. Releasing it here would let later racers win
			// sequentially rather than testing concurrent takeover.
			winners <- lease
		}(i)
	}
	wg.Wait()
	close(winners)

	if got := len(winners); got != 1 {
		t.Errorf("expected exactly 1 racer to win the expired lease, got %d", got)
	}
	for lease := range winners {
		lease.Close()
	}
}

// TestAcquireLease_CanceledLeavesNoLease cancels an acquire while its INSERT
// waits on a row lock. Dials fail after the cancel, so pgx's cancel request
// cannot stop the INSERT.
func TestAcquireLease_CanceledLeavesNoLease(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	cfg, err := pgxpool.ParseConfig(containerDSN)
	if err != nil {
		t.Fatalf("parsing DSN: %v", err)
	}
	cfg.MaxConns = 1
	var refuseDials atomic.Bool
	var dialer net.Dialer
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if refuseDials.Load() {
			return nil, errors.New("dials refused")
		}
		return dialer.DialContext(ctx, network, addr)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("creating pool: %v", err)
	}
	t.Cleanup(pool.Close)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquiring connection: %v", err)
	}
	pid := conn.Conn().PgConn().PID()
	conn.Release()
	p := &Persistence{pool: pool, leaseTTL: defaultLeaseTTL}

	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at) VALUES
		('canceled', 'old', clock_timestamp() - interval '1 minute')`); err != nil {
		t.Fatalf("seeding lease: %v", err)
	}
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("beginning holder transaction: %v", err)
	}
	defer holder.Rollback(ctx) //nolint:errcheck // no-op once committed
	if _, err := holder.Exec(ctx, `SELECT 1 FROM leases WHERE key = 'canceled' FOR UPDATE`); err != nil {
		t.Fatalf("locking row: %v", err)
	}

	acquireCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := p.AcquireLease(acquireCtx, "canceled")
		done <- err
	}()
	waitForQuery(t, s, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock')`, pid)

	refuseDials.Store(true)
	cancel()
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("releasing row lock: %v", err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("AcquireLease after cancel: got %v, want context.Canceled", err)
	}
	// The INSERT can outlive AcquireLease.
	waitForQuery(t, s, `SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active')`, pid)

	if got := countLeases(t, s, "canceled"); got != 0 {
		t.Errorf("lease rows after canceled AcquireLease = %d, want 0", got)
	}
}

// waitForQuery polls query with $1 = pid until it returns true.
func waitForQuery(t *testing.T, s *Persistence, query string, pid uint32) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var ok bool
		if err := s.pool.QueryRow(context.Background(), query, pid).Scan(&ok); err != nil {
			t.Fatalf("polling %q: %v", query, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out polling %q", query)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCleanupExpiredLeases_UsesExpiresAtIndex guards cleanupExpiredLeasesQuery's query plan.
func TestCleanupExpiredLeases_UsesExpiresAtIndex(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	const expiredRows = leaseCleanupBatch + 500
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO leases (key, token, expires_at)
		SELECT 'active-' || i, 'live', statement_timestamp() + interval '1 hour'
		FROM generate_series(1, 2000) AS i
		UNION ALL
		SELECT 'expired-' || i, 'old', statement_timestamp() - interval '1 minute'
		FROM generate_series(1, $1) AS i`, expiredRows); err != nil {
		t.Fatalf("seeding leases: %v", err)
	}
	if _, err := s.pool.Exec(ctx, `ANALYZE leases`); err != nil {
		t.Fatalf("analyzing leases: %v", err)
	}

	rows, err := s.pool.Query(ctx, "EXPLAIN "+cleanupExpiredLeasesQuery, leaseCleanupBatch)
	if err != nil {
		t.Fatalf("explaining cleanupExpiredLeasesQuery: %v", err)
	}
	defer rows.Close()

	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scanning explain row: %v", err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating explain rows: %v", err)
	}

	got := plan.String()
	if !strings.Contains(got, "leases_expires_at_idx") || !strings.Contains(got, "Index Cond:") {
		t.Errorf("cleanupExpiredLeasesQuery plan did not use leases_expires_at_idx with an Index Cond:\n%s", got)
	}
	if !strings.Contains(got, "Tid Scan") {
		t.Errorf("cleanupExpiredLeasesQuery plan did not use a Tid Scan on the outer DELETE:\n%s", got)
	}
	if strings.Contains(got, "Seq Scan") || strings.Contains(got, "HashAggregate") {
		t.Errorf("cleanupExpiredLeasesQuery plan unexpectedly contained Seq Scan or HashAggregate:\n%s", got)
	}
}
