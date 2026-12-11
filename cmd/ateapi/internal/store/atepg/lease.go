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
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

// defaultLeaseTTL is how long a lease may go unrenewed before another client
// can reclaim it.
const defaultLeaseTTL = 30 * time.Second

// leaseCleanupBatch bounds one DELETE of a cleanup pass, so a backlog of
// expired rows drains over several short statements rather than one long
// one holding many row locks.
const leaseCleanupBatch = 1000

// leaseQueryTimeout bounds lease queries that ignore the caller's cancellation.
const leaseQueryTimeout = 5 * time.Second

func (p *Persistence) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	ttl := p.leaseTTL
	token := uuid.NewString()
	// Acquisition runs before any workflow step span opens, so log the
	// query's duration to make this window attributable.
	t := time.Now()
	acquired, err := p.acquireLease(ctx, key, token, ttl)
	dAcquire := time.Since(t)
	slog.InfoContext(ctx, "PostgreSQL lease acquisition finished",
		slog.String("key", key),
		slog.Bool("acquired", acquired && err == nil),
		slog.Duration("acquire", dAcquire))
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, store.ErrLeaseConflict
	}

	leaseCtx, cancel := context.WithCancel(ctx)
	renewalDone := make(chan struct{})
	go func() {
		defer close(renewalDone)
		defer cancel()
		p.renewLeaseLoop(leaseCtx, key, token, ttl)
	}()

	closeFn := func() {
		// Close runs after the last workflow step span ends but inside the
		// operation, so log its two waits: the renewal goroutine may be
		// mid-query when cancelled, and the release DELETE may wait on a
		// concurrent write to the same row.
		t := time.Now()
		cancel()
		<-renewalDone
		dRenewalStop := time.Since(t)

		releaseCtx, releaseCancel := context.WithTimeout(context.Background(), leaseQueryTimeout)
		defer releaseCancel()
		t = time.Now()
		if err := p.releaseLease(releaseCtx, key, token); err != nil {
			slog.WarnContext(releaseCtx, "failed to release PostgreSQL lease, relying on TTL to reclaim it", "key", key, "error", err)
		}
		slog.InfoContext(releaseCtx, "PostgreSQL lease released",
			slog.String("key", key),
			slog.Duration("renewal_stop", dRenewalStop),
			slog.Duration("release", time.Since(t)))
	}
	return store.NewLease(leaseCtx, closeFn), nil
}

// cleanupExpiredLeasesQuery deletes one batch of expired leases via
// leases_expires_at_idx. It uses statement_timestamp() (STABLE) rather than
// clock_timestamp() (VOLATILE) because PostgreSQL cannot use a VOLATILE
// expression as an index condition. ORDER BY expires_at keeps the inner scan
// on the index when expired rows exceed leaseCleanupBatch. Without it,
// PostgreSQL falls back to an inner Seq Scan. Materializing the subquery with
// = ANY(ARRAY(...)) instead of IN avoids a HashAggregate on ctid (which lacks
// statistics and triggers a Hash Join with an outer Seq Scan) and runs the
// outer DELETE as a single Tid Scan.
const cleanupExpiredLeasesQuery = `
	DELETE FROM leases
	WHERE ctid = ANY(ARRAY(
		SELECT ctid FROM leases
		WHERE expires_at <= statement_timestamp()
		ORDER BY expires_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED))`

// cleanupExpiredLeases deletes expired lease rows and returns how many it
// removed. Acquisition reclaims an expired row for its own key by itself, so
// this only keeps rows for keys nobody asks for again from accumulating. It
// runs from the maintenance loop.
//
// Rows are taken in batches with SKIP LOCKED, so a pass never waits on a
// concurrent acquire reclaiming a row or on another replica's pass, and two
// replicas cleaning at once delete disjoint rows. A pass keeps going while
// batches come back full and stops on the first short one.
func (p *Persistence) cleanupExpiredLeases(ctx context.Context) (int64, error) {
	var deleted int64
	for {
		tag, err := p.watchPool.Exec(ctx, cleanupExpiredLeasesQuery, leaseCleanupBatch)
		if err != nil {
			return deleted, fmt.Errorf("deleting expired leases: %w", err)
		}
		deleted += tag.RowsAffected()
		if tag.RowsAffected() < leaseCleanupBatch {
			return deleted, nil
		}
	}
}

func (p *Persistence) acquireLease(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, fmt.Errorf("acquiring lease for %q: %w", key, ctxErr)
	}
	// PostgreSQL can still commit the batch after a cancel. Wait for it, up
	// to leaseQueryTimeout past the cancel, and release the row if the caller
	// is gone.
	queryCtx, cancelQuery := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelQuery()
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(leaseQueryTimeout, cancelQuery) })
	defer stop()

	// SendBatch keeps both statements in one transaction on one connection.
	// Refresh the TTL after the upsert has finished waiting for a row lock.
	batch := &pgx.Batch{}
	batch.Queue(`
		INSERT INTO leases (key, token, expires_at)
		VALUES ($1, $2, clock_timestamp() + make_interval(secs => $3))
		ON CONFLICT (key) DO UPDATE
		SET token = EXCLUDED.token,
		    expires_at = EXCLUDED.expires_at
		WHERE leases.expires_at <= clock_timestamp()`, key, token, ttl.Seconds())
	batch.Queue(`
		UPDATE leases
		SET expires_at = clock_timestamp() + make_interval(secs => $3)
		WHERE key = $1 AND token = $2
		RETURNING key`, key, token, ttl.Seconds())
	results := p.pool.SendBatch(queryCtx, batch)
	_, err := results.Exec()
	var returnedKey string
	if err == nil {
		err = results.QueryRow().Scan(&returnedKey)
	}
	if closeErr := results.Close(); closeErr != nil {
		err = closeErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if err == nil {
			if releaseErr := p.releaseLease(queryCtx, key, token); releaseErr != nil {
				slog.WarnContext(ctx, "failed to release PostgreSQL lease of a canceled acquisition, relying on TTL to reclaim it", "key", key, "error", releaseErr)
			}
		}
		return false, fmt.Errorf("acquiring lease for %q: %w", key, ctxErr)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("acquiring lease for %q: %w", key, err)
	}
	return true, nil
}

const (
	renewIntervalDivisor    = 3
	renewRetryPeriodDivisor = 10
	renewDeadlineFraction   = 2.0 / 3.0
)

func (p *Persistence) renewLeaseLoop(ctx context.Context, key, token string, ttl time.Duration) {
	interval := ttl / renewIntervalDivisor
	renewDeadline := time.Duration(float64(ttl) * renewDeadlineFraction)

	lastRenewed := time.Now()
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			renewCtx, cancel := context.WithDeadline(ctx, lastRenewed.Add(renewDeadline))
			renewed := p.tryRenewLease(renewCtx, key, token, ttl)
			cancel()
			if !renewed {
				return
			}
			lastRenewed = time.Now()
			timer.Reset(interval)
		}
	}
}

func (p *Persistence) tryRenewLease(ctx context.Context, key, token string, ttl time.Duration) bool {
	retryPeriod := ttl / renewRetryPeriodDivisor
	retry := time.NewTimer(0)
	defer retry.Stop()

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				slog.WarnContext(ctx, "failed to renew PostgreSQL lease before its deadline", "key", key)
			}
			return false
		case <-retry.C:
			renewed, err := p.renewLease(ctx, key, token, ttl)
			if ctx.Err() != nil {
				return false
			}
			switch {
			case err == nil && renewed:
				return true
			case err == nil:
				slog.WarnContext(ctx, "PostgreSQL lease renewal found lease no longer owned", "key", key)
				return false
			default:
				slog.WarnContext(ctx, "failed to renew PostgreSQL lease, retrying", "key", key, "error", err)
				retry.Reset(retryPeriod)
			}
		}
	}
}

func (p *Persistence) renewLease(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	var returnedKey string
	err := p.pool.QueryRow(ctx, `
		UPDATE leases
		SET expires_at = clock_timestamp() + make_interval(secs => $3)
		WHERE key = $1 AND token = $2 AND expires_at > clock_timestamp()
		RETURNING key`, key, token, ttl.Seconds()).Scan(&returnedKey)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("renewing lease for %q: %w", key, err)
	}
	return true, nil
}

func (p *Persistence) releaseLease(ctx context.Context, key, token string) error {
	if _, err := p.pool.Exec(ctx, `DELETE FROM leases WHERE key = $1 AND token = $2`, key, token); err != nil {
		return fmt.Errorf("releasing lease for %q: %w", key, err)
	}
	return nil
}
