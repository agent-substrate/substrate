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

// Tests for the worker outbox (outbox.go): transactional append, watch
// delivery and its safety fences, partition maintenance/retention, and the
// dedicated watch pool. Shared container fixtures live in atepg_test.go.

package atepg

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

// TestConnect_DedicatedWatchPool covers the auxiliary-pool path only Connect
// takes (the rest of the suite uses NewPersistence, where every operation
// shares the caller's pool).
func TestConnect_DedicatedWatchPool(t *testing.T) {
	requirePool(t) // ensures the container is up and containerDSN is set
	ctx := context.Background()

	p, err := Connect(ctx, testConnectConfig("public"))
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer p.pool.Close()
	defer p.Close()

	if p.watchPool == p.pool {
		t.Fatal("Connect did not create a dedicated watch pool")
	}
	if !p.ownsWatchPool {
		t.Fatal("Connect must own the watch pool so Close releases it")
	}
	if p.ownerPool == p.pool || p.ownerPool == p.watchPool || !p.ownsOwnerPool {
		t.Fatal("Connect must own a dedicated owner pool")
	}
	if got := p.watchPool.Config().MaxConns; got != watchPoolMaxConns {
		t.Fatalf("watch pool MaxConns = %d, want %d", got, watchPoolMaxConns)
	}
	if got := p.ownerPool.Config().MaxConns; got != ownerPoolMaxConns {
		t.Fatalf("owner pool MaxConns = %d, want %d", got, ownerPoolMaxConns)
	}
	var watchSeqScan, watchBitmapScan string
	if err := p.watchPool.QueryRow(ctx, `SELECT current_setting('enable_seqscan'), current_setting('enable_bitmapscan')`).Scan(&watchSeqScan, &watchBitmapScan); err != nil {
		t.Fatalf("reading watchPool planner settings: %v", err)
	}
	if watchSeqScan != "on" || watchBitmapScan != "on" {
		t.Fatalf("watchPool enable_seqscan=%q enable_bitmapscan=%q, want both on (planner overrides must be scoped to outbox polls)", watchSeqScan, watchBitmapScan)
	}

	clearAll(t, p)
	watch, err := p.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()
	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "watchpool-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "watchpool-pod",
	}
	if _, err := p.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}
	select {
	case event := <-watch.Events:
		if event.Type != store.WorkerEventCreated || event.Worker.GetWorkerPod() != "watchpool-pod" {
			t.Fatalf("unexpected event %v %s", event.Type, event.Worker.GetWorkerPod())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event through the watch pool")
	}
}

// TestWorkerEvent_OnlyAfterCommit proves the doc's atomicity claim: a
// worker write's outbox insert shares the write's transaction, so a
// rolled-back write never produces an event, while a committed write always
// does.
func TestWorkerEvent_OnlyAfterCommit(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	watch, err := s.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	const workerName = "6e4d2f81-b3a9-4c05-8e72-1f9d4a0c7b63"
	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: workerName},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod",
		WorkerPodUid:    workerName,
	}
	protoBytes, err := proto.Marshal(worker)
	if err != nil {
		t.Fatalf("marshaling worker: %v", err)
	}

	// Write the row and roll back instead of committing: no event should
	// ever arrive, proving the outbox insert is undone with the rest of the
	// transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO workers (name, uid, version, proto)
		VALUES ($1, $2, $3, $4)`,
		workerName, "rolled-back-uid", int64(1), protoBytes); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`, []byte("rolled-back-payload")); err != nil {
		t.Fatalf("outbox insert failed: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	select {
	case event := <-watch.Events:
		t.Fatalf("received event %+v from a rolled-back transaction; the outbox insert must be undone with the rest of the transaction", event)
	case <-time.After(500 * time.Millisecond):
		// Expected: nothing arrives.
	}

	// The equivalent committed write must produce an event.
	if _, err := s.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}
	select {
	case event := <-watch.Events:
		if event.Type != store.WorkerEventCreated {
			t.Errorf("expected WorkerEventCreated, got %v", event.Type)
		}
		// CreateWorker assigns the uid, version and timestamps server-side.
		want := proto.Clone(worker).(*ateapi.Worker)
		want.Metadata.Version = 1
		if diff := cmp.Diff(want, event.Worker, protocmp.Transform(),
			protocmp.IgnoreFields(&ateapi.ResourceMetadata{}, "uid", "create_time", "update_time")); diff != "" {
			t.Errorf("event worker mismatch (-want +got):\n%s", diff)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event from a committed write")
	}
}

// TestWatchWorkers_OutOfOrderCommitNotSkipped reproduces the commit-order
// gap: xids are assigned at a transaction's first write but rows appear at
// COMMIT, so a transaction holding a lower xid can commit after a
// higher-xid sibling. A watcher that advanced past every visible row would
// skip the in-flight one and lose its event permanently. The xmin fence
// must instead hold the committed sibling back until the older
// transaction resolves, then deliver both in order.
func TestWatchWorkers_OutOfOrderCommitNotSkipped(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	watch, err := s.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	mkPayload := func(pod string) []byte {
		payload, err := marshalWorkerEvent(store.WorkerEventCreated,
			&ateapi.Worker{
				Metadata:        &ateapi.ResourceMetadata{Name: pod},
				WorkerNamespace: "ns", WorkerPool: "pool", WorkerPod: pod,
			})
		if err != nil {
			t.Fatalf("marshaling event for %q: %v", pod, err)
		}
		return payload
	}

	// tx1 appends first (lower xid) and stays open.
	tx1, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx1 failed: %v", err)
	}
	defer tx1.Rollback(ctx) //nolint:errcheck // no-op once committed
	if _, err := tx1.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`, mkPayload("first-xid-late-commit")); err != nil {
		t.Fatalf("tx1 outbox insert failed: %v", err)
	}

	// tx2 appends second (higher xid) and commits immediately.
	tx2, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2 failed: %v", err)
	}
	if _, err := tx2.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`, mkPayload("second-xid-early-commit")); err != nil {
		t.Fatalf("tx2 outbox insert failed: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("tx2 Commit failed: %v", err)
	}

	// While tx1 is in flight, tx2's committed event must be held back by
	// the xmin fence — otherwise the cursor has already skipped tx1's row.
	select {
	case event := <-watch.Events:
		t.Fatalf("event %q delivered while an older feed transaction was still in flight; its sibling event is now unreachable", event.Worker.GetWorkerPod())
	case <-time.After(500 * time.Millisecond):
		// Expected: fence holds both events back.
	}

	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit failed: %v", err)
	}

	var got []string
	for len(got) < 2 {
		select {
		case event := <-watch.Events:
			got = append(got, event.Worker.GetWorkerPod())
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for both events; delivered so far: %v", got)
		}
	}
	want := []string{"first-xid-late-commit", "second-xid-early-commit"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("event delivery order mismatch (-want +got):\n%s", diff)
	}
}

// TestWorkerOutboxPartitionRetention verifies partition-based
// retention: an hourly partition wholly past outboxRetentionAge is
// dropped (with its greatest xid recorded in worker_outbox_trim), fresh
// rows survive, and aged strays in the DEFAULT partition are trimmed by the
// row-wise fallback.
func TestWorkerOutboxPartitionRetention(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	// A partition two hours back, holding one aged event.
	stale := time.Now().UTC().Add(-2 * time.Hour)
	if err := s.createWorkerOutboxPartitions(ctx, 0, stale); err != nil {
		t.Fatalf("creating stale partition failed: %v", err)
	}
	var staleXid string
	if err := s.pool.QueryRow(ctx, `INSERT INTO worker_outbox (payload, created_at) VALUES ($1, $2) RETURNING xid::text`,
		[]byte("old"), stale).Scan(&staleXid); err != nil {
		t.Fatalf("inserting aged row failed: %v", err)
	}
	// An aged stray in the DEFAULT partition (no hourly partition covers a
	// day ago), and a fresh row in the current partition.
	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (payload, created_at) VALUES ($1, now() - interval '1 day')`, []byte("stray")); err != nil {
		t.Fatalf("inserting default-partition stray failed: %v", err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`, []byte("fresh")); err != nil {
		t.Fatalf("inserting fresh row failed: %v", err)
	}

	if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
		t.Fatalf("maintainWorkerOutboxPartitions failed: %v", err)
	}

	var staleExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`,
		workerOutboxPartitionName(stale)).Scan(&staleExists); err != nil {
		t.Fatalf("checking stale partition failed: %v", err)
	}
	if staleExists {
		t.Errorf("stale partition %s still exists, want dropped", workerOutboxPartitionName(stale))
	}
	var remaining int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM worker_outbox`).Scan(&remaining); err != nil {
		t.Fatalf("counting remaining rows failed: %v", err)
	}
	if remaining != 1 {
		t.Errorf("%d rows remain, want 1 (the fresh row; aged partition row and default stray gone)", remaining)
	}
	var trim bool
	if err := s.pool.QueryRow(ctx, `SELECT (SELECT xid FROM worker_outbox_trim) >= $1::xid8`, staleXid).Scan(&trim); err != nil {
		t.Fatalf("reading trim mark failed: %v", err)
	}
	if !trim {
		t.Errorf("trim mark does not cover dropped partition's xid %s", staleXid)
	}
}

// TestOutboxMaintenance_SingleMaintainer verifies the retention
// election: while another replica holds the advisory lock, a pass skips
// retention cleanly (no error, nothing dropped); once released, the next
// pass does the work. (Partition creation is deliberately unelected.)
func TestOutboxMaintenance_SingleMaintainer(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	stale := time.Now().UTC().Add(-2 * time.Hour)
	if err := s.createWorkerOutboxPartitions(ctx, 0, stale); err != nil {
		t.Fatalf("creating stale partition failed: %v", err)
	}

	// Another "replica" mid-pass: hold the advisory lock in an open
	// transaction of our own.
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin holder failed: %v", err)
	}
	defer holder.Rollback(ctx) //nolint:errcheck // released below
	if _, err := holder.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext(current_database() || ':' || $1))`, outboxMaintenanceLockKey); err != nil {
		t.Fatalf("taking maintenance lock failed: %v", err)
	}

	if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
		t.Fatalf("pass with lock held must skip cleanly, got: %v", err)
	}
	var staleExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, workerOutboxPartitionName(stale)).Scan(&staleExists); err != nil {
		t.Fatalf("checking stale partition failed: %v", err)
	}
	if !staleExists {
		t.Fatal("stale partition was dropped by a pass that lost the election")
	}

	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("releasing maintenance lock failed: %v", err)
	}
	if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
		t.Fatalf("pass after lock release failed: %v", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, workerOutboxPartitionName(stale)).Scan(&staleExists); err != nil {
		t.Fatalf("re-checking stale partition failed: %v", err)
	}
	if staleExists {
		t.Error("stale partition survived a pass that held the election")
	}
}

// TestWorkerEvents_OneRowPerTransaction pins the invariant the xid-only
// watch cursor rests on: writeAndAppendEvent appends exactly one outbox row
// per transaction, so xids are distinct across the outbox and a poll batch
// can never split a same-xid group.
func TestWorkerEvents_OneRowPerTransaction(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "one-row-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod",
	}
	if _, err := s.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		stored, err := s.GetWorker(ctx, "one-row-worker")
		if err != nil {
			t.Fatalf("GetWorker failed: %v", err)
		}
		if _, err := s.UpdateWorker(ctx, "one-row-worker", store.PreconditionFrom(stored), func(*ateapi.Worker) error {
			return nil
		}); err != nil {
			t.Fatalf("UpdateWorker %d failed: %v", i, err)
		}
	}
	if _, err := s.DeleteWorker(ctx, "one-row-worker", store.Precondition{}); err != nil {
		t.Fatalf("DeleteWorker failed: %v", err)
	}

	var total, distinct int
	if err := s.pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT xid) FROM worker_outbox`).Scan(&total, &distinct); err != nil {
		t.Fatalf("counting outbox rows failed: %v", err)
	}
	if total == 0 || total != distinct {
		t.Errorf("feed has %d rows but %d distinct xids; the one-row-per-transaction invariant is broken", total, distinct)
	}
}

// TestWatchWorkers_DeliveryFencedByOldestTransaction documents the xmin
// fence's real bound: one old transaction anywhere holds back outbox delivery
// of everything committed after it, for as long as it lives.
func TestWatchWorkers_DeliveryFencedByOldestTransaction(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	watch, err := s.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	// An unrelated transaction that merely holds an xid.
	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin blocker failed: %v", err)
	}
	defer blocker.Rollback(ctx) //nolint:errcheck // released below

	if _, err := blocker.Exec(ctx, `SELECT pg_current_xact_id()`); err != nil {
		t.Fatalf("assigning blocker xid failed: %v", err)
	}

	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "fenced-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "fenced",
	}
	if _, err := s.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}

	// The commit-time copy is published in-process and never sees the fence.
	// The fence governs the outbox copy that follows it.
	select {
	case <-watch.Events:
	case <-time.After(2 * time.Second):
		t.Fatal("commit-time copy not delivered")
	}

	select {
	case event := <-watch.Events:
		t.Fatalf("outbox copy of %+v delivered through the fence while an older transaction was in flight", event)
	case <-time.After(600 * time.Millisecond):
		// Expected: committed but fenced behind the blocker's xid.
	}

	if err := blocker.Rollback(ctx); err != nil {
		t.Fatalf("ending blocker failed: %v", err)
	}
	select {
	case event := <-watch.Events:
		if got := event.Worker.GetWorkerPod(); got != "fenced" {
			t.Errorf("delivered %q, want %q", got, "fenced")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("event not delivered after the fencing transaction ended")
	}
}

// TestClose_StopsMaintenance pins that Close ends the background
// maintenance goroutine (main.go defers it for exactly this): Close blocks
// on the loop's done channel, so its return IS the assertion.
func TestClose_StopsMaintenance(t *testing.T) {
	ctx := context.Background()
	p, err := NewPersistence(ctx, requirePool(t))
	if err != nil {
		t.Fatalf("NewPersistence failed: %v", err)
	}
	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not stop the maintenance loop")
	}
}

// TestPollQueryPlanStaysOnIndex pins the poll's plan shape against the
// output-column shadowing bug: an unaliased xid::text captures the bare
// ORDER BY name, sorting xids as text — which both diverges from the
// cursor predicate's xid8 order (silently skipping events across digit
// boundaries) and forces full scans with a top-N sort. Behavioral tests
// cannot see this; the plan can.
func TestPollQueryPlanStaysOnIndex(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	// Seed enough rows (and stats) for the planner to have a real choice:
	// on empty partitions it costs bitmap scans plus an explicit Sort as
	// cheapest regardless of the index, which would make the Merge Append
	// assertion below vacuously unreachable.
	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (payload) SELECT 'x'::bytea FROM generate_series(1, 3000)`); err != nil {
		t.Fatalf("seeding outbox rows failed: %v", err)
	}
	if _, err := s.pool.Exec(ctx, `ANALYZE worker_outbox`); err != nil {
		t.Fatalf("ANALYZE failed: %v", err)
	}

	rows, err := s.pool.Query(ctx, "EXPLAIN "+pollWorkerOutboxSQL, "100", outboxBatch)
	if err != nil {
		t.Fatalf("EXPLAIN failed: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scanning plan line: %v", err)
		}
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	got := plan.String()
	if strings.Contains(got, "::text") {
		t.Errorf("poll plan sorts by a text expression (output-column shadowing is back):\n%s", got)
	}
	if !strings.Contains(got, "Merge Append") {
		t.Errorf("poll plan is not an index-ordered Merge Append:\n%s", got)
	}
}

// TestOutboxMaintenance_ConcurrentPassesAreHarmless backs the doc's
// claim: two replicas racing a maintenance pass produce no errors and the
// correct end state (one wins the election, the loser skips).
func TestOutboxMaintenance_ConcurrentPassesAreHarmless(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	replica, err := NewPersistence(ctx, s.pool)
	if err != nil {
		t.Fatalf("second Persistence failed: %v", err)
	}
	t.Cleanup(replica.Close)

	stale := time.Now().UTC().Add(-2 * time.Hour)
	if err := s.createWorkerOutboxPartitions(ctx, 0, stale); err != nil {
		t.Fatalf("creating stale partition failed: %v", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, p := range []*Persistence{s, replica} {
		wg.Add(1)
		go func(i int, p *Persistence) {
			defer wg.Done()
			errs[i] = p.maintainWorkerOutboxPartitions(ctx)
		}(i, p)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent pass %d returned error: %v", i, err)
		}
	}
	var staleExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, workerOutboxPartitionName(stale)).Scan(&staleExists); err != nil {
		t.Fatalf("checking stale partition failed: %v", err)
	}
	if staleExists {
		t.Error("stale partition survived both concurrent passes")
	}
}

// TestWorkerOutboxPartitionsAreUnlogged pins the maintenance profile the
// schema documents: every outbox partition must be UNLOGGED (relpersistence
// 'u') with autovacuum disabled (all are insert-only and discarded whole,
// by drop or truncate — an in-window insert-autovacuum is a measured p99
// spike); and worker_outbox_trim — the loss-detection high-water mark —
// must remain logged so it survives a crash.
func TestWorkerOutboxPartitionsAreUnlogged(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	rows, err := s.pool.Query(ctx, `
		SELECT c.relname, c.relpersistence, COALESCE(array_to_string(c.reloptions, ','), '') FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class parent ON parent.oid = i.inhparent
		WHERE parent.relname = 'worker_outbox'`)
	if err != nil {
		t.Fatalf("listing outbox partitions: %v", err)
	}
	defer rows.Close()
	checked := 0
	for rows.Next() {
		var name, persistence, options string
		if err := rows.Scan(&name, &persistence, &options); err != nil {
			t.Fatalf("scanning partition row: %v", err)
		}
		if persistence != "u" {
			t.Errorf("partition %s has relpersistence %q, want 'u' (unlogged)", name, persistence)
		}
		if !strings.Contains(options, "autovacuum_enabled=off") {
			t.Errorf("partition %s does not disable autovacuum (reloptions %q)", name, options)
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("no outbox partitions found to check")
	}
	var trimPersistence string
	if err := s.pool.QueryRow(ctx, `SELECT relpersistence FROM pg_class WHERE relname = 'worker_outbox_trim'`).Scan(&trimPersistence); err != nil {
		t.Fatalf("checking worker_outbox_trim persistence: %v", err)
	}
	if trimPersistence != "p" {
		t.Errorf("worker_outbox_trim has relpersistence %q, want 'p' (logged) — the trim mark must survive a crash", trimPersistence)
	}
}

// The restart escape hatch (a changed pg_postmaster_start_time() closes
// the watch, because a restart truncates the UNLOGGED feed) has no e2e
// test here: restarting the testcontainer remaps its host port, severing
// the pool permanently — unlike production, where the database endpoint is
// stable across restarts. The comparison itself is four lines in
// WatchWorkers' poll loop; the trimmed-past-cursor test below covers the
// shared close-for-resync path.

// TestWatchWorkers_ClosesWhenTrimmedPastCursor verifies the retention
// escape hatch: when rows a watcher has not consumed are deleted out from
// under it (a retention trim on a badly lagging watcher), the watcher must
// close its channel — the signal consumers treat as resync-and-relist —
// rather than silently skip the gap.
func TestWatchWorkers_ClosesWhenTrimmedPastCursor(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	watch, err := s.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	// Deliver one event normally so the cursor is established.
	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "trim-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod",
	}
	if _, err := s.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}
	select {
	case <-watch.Events:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the first event")
	}

	// Atomically append three events and trim them away unconsumed —
	// the watcher never gets a chance to see them, exactly as if
	// retention took rows a lagging watcher had not reached.
	payload, err := marshalWorkerEvent(store.WorkerEventUpdated, worker)
	if err != nil {
		t.Fatalf("marshaling event: %v", err)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed
	if _, err := tx.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1), ($1), ($1)`, payload); err != nil {
		t.Fatalf("outbox inserts failed: %v", err)
	}
	// Mirrors trimWorkerChangesDefault's shape: the mark is the deleted
	// set's greatest xid. (The three rows above share one transaction —
	// fine here: this test only needs the recorded mark to land past the
	// watcher's cursor, and deletes everything the watcher has not seen.)
	if _, err := tx.Exec(ctx, `
		WITH doomed AS (
			DELETE FROM worker_outbox WHERE xid > (SELECT COALESCE((SELECT xid FROM worker_outbox_trim), '0'::xid8))
			RETURNING xid
		)
		INSERT INTO worker_outbox_trim (xid)
		SELECT xid FROM doomed ORDER BY xid DESC LIMIT 1
		ON CONFLICT (id) DO UPDATE SET xid = EXCLUDED.xid
		WHERE EXCLUDED.xid > worker_outbox_trim.xid`); err != nil {
		t.Fatalf("trim failed: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	// The watcher must close the channel, not deliver past the gap.
	select {
	case event, ok := <-watch.Events:
		if ok {
			t.Fatalf("received event %+v past a trimmed gap; expected the channel to close for resync", event)
		}
		// Expected: channel closed.
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the watch channel to close after a trim past the cursor")
	}
}

// TestPartitionCreation_UnwedgesFromStrayedDefault reproduces the
// self-wedging order caught in review: creation stalls past the lead while
// writes continue, strays land in DEFAULT with current-range timestamps, and
// CREATE ... PARTITION OF for that range then fails outright — permanently,
// since maintenance returns before its strays cleanup and boot fails the
// same way. The fix retries creation with a same-transaction truncate of the
// strays; this test drills the exact scenario.
func TestPartitionCreation_UnwedgesFromStrayedDefault(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	// Stay clear of a partition boundary so the stray and the re-created
	// partition land in the same range.
	now := time.Now().UTC()
	if rem := now.Truncate(outboxPartitionInterval).Add(outboxPartitionInterval).Sub(now); rem < 5*time.Second {
		time.Sleep(rem + time.Second)
		now = time.Now().UTC()
	}

	// Simulate the stall: the current range's partition does not exist.
	if _, err := s.pool.Exec(ctx, `DROP TABLE `+workerOutboxPartitionName(now)); err != nil {
		t.Fatalf("dropping current partition: %v", err)
	}
	// A write during the stall detours into DEFAULT.
	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "wedge-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "wedge-pod",
	}
	if _, err := s.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker during stall: %v", err)
	}
	var strays bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_outbox_default)`).Scan(&strays); err != nil {
		t.Fatalf("checking DEFAULT: %v", err)
	}
	if !strays {
		t.Fatal("expected the stall-window write to land in the DEFAULT partition")
	}

	// The stall clears: creation must dig itself out (pre-fix this returned
	// SQLSTATE 23514 forever, and NewPersistence failed the same way).
	if err := s.createWorkerOutboxPartitions(ctx, 0, outboxPartitionLeadTimes(now)...); err != nil {
		t.Fatalf("createWorkerOutboxPartitions did not un-wedge: %v", err)
	}

	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_outbox_default)`).Scan(&strays); err != nil {
		t.Fatalf("re-checking DEFAULT: %v", err)
	}
	if strays {
		t.Fatal("DEFAULT partition still holds strays after the rescue")
	}
	var partitionExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, workerOutboxPartitionName(now)).Scan(&partitionExists); err != nil {
		t.Fatalf("checking recreated partition: %v", err)
	}
	if !partitionExists {
		t.Fatal("current-range partition was not recreated")
	}
	// The truncated stray was never trim-covered before the fix; the rescue
	// must have recorded it so lagging watchers resync rather than skip.
	var trimSet bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_outbox_trim WHERE xid > '0'::xid8)`).Scan(&trimSet); err != nil {
		t.Fatalf("checking trim mark: %v", err)
	}
	if !trimSet {
		t.Fatal("rescue did not record a trim mark for the truncated strays")
	}
}

// TestOutboxMaintenance_NoDeadlockWithConcurrentWriters drills the measured
// child-vs-parent lock-order deadlock: writers route into DEFAULT exactly
// when the stray cleanup runs (that's the truncate path's precondition, not
// a coincidence), and writers lock parent-then-child while a single
// truncate+drops transaction locked child-then-parent. With retention split
// into two transactions and the wedge rescue locking the parent first, no
// interleaving can cycle. Pre-fix this test deadlocked (SQLSTATE 40P01)
// within an iteration or two.
func TestOutboxMaintenance_NoDeadlockWithConcurrentWriters(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	now := time.Now().UTC()
	if rem := now.Truncate(outboxPartitionInterval).Add(outboxPartitionInterval).Sub(now); rem < 10*time.Second {
		time.Sleep(rem + time.Second)
		now = time.Now().UTC()
	}

	// An aged-out partition with a row, so the drops leg has real work.
	old := now.Add(-2*outboxRetentionAge - 2*outboxPartitionInterval)
	if err := s.createWorkerOutboxPartitions(ctx, 0, old); err != nil {
		t.Fatalf("creating expired partition: %v", err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (created_at, payload) VALUES ($1, $2)`,
		old, []byte{byte(store.WorkerEventUpdated)}); err != nil {
		t.Fatalf("seeding expired partition: %v", err)
	}

	// Writers hammering the outbox for the whole test.
	writerCtx, stopWriters := context.WithCancel(ctx)
	defer stopWriters()
	var wg sync.WaitGroup
	writerErr := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; writerCtx.Err() == nil; i++ {
				w := &ateapi.Worker{
					Metadata:        &ateapi.ResourceMetadata{Name: fmt.Sprintf("ddl-worker-%d-%d", g, i)},
					WorkerNamespace: "ns", WorkerPool: "pool", WorkerPod: fmt.Sprintf("ddl-pod-%d-%d", g, i),
				}
				if _, err := s.CreateWorker(writerCtx, w); err != nil && writerCtx.Err() == nil {
					select {
					case writerErr <- fmt.Errorf("writer %d iteration %d: %w", g, i, err):
					default:
					}
					return
				}
			}
		}(g)
	}

	// Repeatedly re-enter the degraded state under live writers: drop the
	// current partition (parent-first, or this helper itself would ABBA),
	// let writes detour into DEFAULT, then run a full maintenance pass —
	// rescue-create, stray cleanup, and drops, all with writers in flight.
	for i := 0; i < 4; i++ {
		if _, err := s.pool.Exec(ctx,
			`DO $$ BEGIN LOCK TABLE worker_outbox IN ACCESS EXCLUSIVE MODE; EXECUTE 'DROP TABLE IF EXISTS `+workerOutboxPartitionName(time.Now().UTC())+`'; END $$`); err != nil {
			t.Fatalf("dropping current partition (iteration %d): %v", i, err)
		}
		time.Sleep(150 * time.Millisecond) // let writers detour into DEFAULT
		if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
			t.Fatalf("maintenance pass %d failed under concurrent writers: %v", i, err)
		}
	}

	stopWriters()
	wg.Wait()
	select {
	case err := <-writerErr:
		t.Fatalf("concurrent writer failed: %v", err)
	default:
	}

	var strays bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_outbox_default)`).Scan(&strays); err != nil {
		t.Fatalf("checking DEFAULT: %v", err)
	}
	if strays {
		t.Fatal("DEFAULT partition still holds strays after maintenance")
	}
	var oldExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, workerOutboxPartitionName(old)).Scan(&oldExists); err != nil {
		t.Fatalf("checking expired partition: %v", err)
	}
	if oldExists {
		t.Fatal("expired partition survived the drops leg")
	}
}

// TestWatchWorkers_ClosesAfterPersistentPollFailure pins the watch
// contract's loss signal for polling outages: transient failures retry with
// the cursor kept (edge case 12), but a persistent failure must close the
// channel within outboxPollFailureCloseAfter so workercache flips not-ready
// and callers fail fast — instead of serving a frozen fleet view for as
// long as the outage lasts. (The postmaster-restart check cannot cover
// this: it fires only after connectivity returns.)
func TestWatchWorkers_ClosesAfterPersistentPollFailure(t *testing.T) {
	requirePool(t)
	ctx := context.Background()

	// Connect so the watcher has its own pool: killing it simulates a
	// persistent outage without touching the shared container pool.
	p, err := Connect(ctx, testConnectConfig("public"))
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	p.pollFailureCloseAfter = 300 * time.Millisecond // before WatchWorkers starts the poller
	defer p.pool.Close()
	defer p.Close()

	watch, err := p.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	p.watchPool.Close() // every subsequent poll now fails

	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-watch.Events:
			if !ok {
				return // closed: the loss signal fired
			}
		case <-deadline:
			t.Fatal("watch did not close after persistent poll failure")
		}
	}
}

// TestWatchWorkers_BaselineDoesNotMaskOwedTrims pins the subscribe-baseline
// corner from review: a transaction that took its xid BEFORE this watch
// subscribed but commits AFTER it is a legitimate owed event — yet with a
// baseline of "highest existing row xid", an already-committed HIGHER xid
// (out-of-order commit) raised the baseline above the owed xid, so when the
// owed row was trimmed while the xmin fence stalled, trim ≤ baseline and the
// fell-behind close never fired: silent loss. The baseline must only cover
// settled history below the cursor's own xmin snapshot.
func TestWatchWorkers_BaselineDoesNotMaskOwedTrims(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	// L: an old in-flight transaction pinning xmin — the fence stall.
	lTx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin L: %v", err)
	}
	defer lTx.Rollback(ctx) //nolint:errcheck
	var xidL string
	if err := lTx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&xidL); err != nil {
		t.Fatalf("assigning L's xid: %v", err)
	}

	// W: takes the next xid now, but commits only after the subscribe.
	wTx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin W: %v", err)
	}
	defer wTx.Rollback(ctx) //nolint:errcheck
	var xidW string
	if err := wTx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&xidW); err != nil {
		t.Fatalf("assigning W's xid: %v", err)
	}

	// C: a LATER xid that commits BEFORE the subscribe — the baseline poison:
	// a visible outbox row whose xid exceeds W's.
	if _, err := s.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "baseline-poison"},
		WorkerNamespace: "ns", WorkerPool: "pool", WorkerPod: "baseline-pod",
	}); err != nil {
		t.Fatalf("CreateWorker (C): %v", err)
	}

	watch, err := s.WatchWorkers(ctx) // cursor = xidL-1; baseline must exclude C's xid (>= xmin)
	if err != nil {
		t.Fatalf("WatchWorkers: %v", err)
	}
	defer watch.Close()

	// W commits its owed event post-subscribe (fenced behind L, undeliverable).
	if _, err := wTx.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`,
		[]byte{byte(store.WorkerEventUpdated)}); err != nil {
		t.Fatalf("W's outbox insert: %v", err)
	}
	if err := wTx.Commit(ctx); err != nil {
		t.Fatalf("committing W: %v", err)
	}

	// Retention drops W's partition while the fence still stalls: record the
	// trim exactly as dropWorkerOutboxPartition would.
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO worker_outbox_trim (xid) VALUES ($1::xid8)
		ON CONFLICT (id) DO UPDATE SET xid = EXCLUDED.xid
		WHERE EXCLUDED.xid > worker_outbox_trim.xid`, xidW); err != nil {
		t.Fatalf("recording trim of W's partition: %v", err)
	}

	// The fell-behind close must fire: trim (xidW) > cursor (xidL-1), and the
	// baseline may not be raised by C's higher-but-already-visible xid.
	// Nothing can be delivered first — everything above xidL is fenced.
	select {
	case event, ok := <-watch.Events:
		if ok {
			t.Fatalf("delivered event %+v through the fence", event)
		}
		// Closed: loss surfaced.
	case <-time.After(5 * time.Second):
		t.Fatal("watch stayed open: the trimmed owed event was silently lost (baseline masked the trim)")
	}
}

// TestUnmarshalWorkerEvent_BoundaryAssertions pins the write-side invariants
// asserted at the read boundary: known event-type byte and a keyable worker.
func TestUnmarshalWorkerEvent_BoundaryAssertions(t *testing.T) {
	valid, err := marshalWorkerEvent(store.WorkerEventUpdated, &ateapi.Worker{
		Metadata: &ateapi.ResourceMetadata{Name: "w1"},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for name, tc := range map[string]struct {
		payload []byte
		wantErr bool
	}{
		"valid":             {valid, false},
		"empty":             {nil, true},
		"unknown type byte": {[]byte{0xff, 0x00}, true},
		"type byte only":    {[]byte{byte(store.WorkerEventCreated)}, true}, // empty proto = nameless
		"garbage proto":     {append([]byte{byte(store.WorkerEventCreated)}, 0xde, 0xad, 0xbe), true},
		"nameless worker":   {func() []byte { b, _ := marshalWorkerEvent(store.WorkerEventDeleted, &ateapi.Worker{}); return b }(), true},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := unmarshalWorkerEvent(tc.payload)
			if (err != nil) != tc.wantErr {
				t.Fatalf("unmarshalWorkerEvent() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

// TestWatchWorkers_ClosesOnCorruptPayload pins close-over-skip: a payload
// that fails the boundary checks must close the watch (loss surfaced,
// relist repairs) rather than advance the cursor past it silently.
func TestWatchWorkers_ClosesOnCorruptPayload(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	watch, err := s.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers: %v", err)
	}
	defer watch.Close()

	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (payload) VALUES ($1)`,
		[]byte{0xff, 0xde, 0xad}); err != nil {
		t.Fatalf("inserting corrupt payload: %v", err)
	}

	select {
	case event, ok := <-watch.Events:
		if ok {
			t.Fatalf("delivered event %+v from a corrupt payload", event)
		}
		// Closed: the loss signal fired.
	case <-time.After(5 * time.Second):
		t.Fatal("watch stayed open past a corrupt payload (silent skip)")
	}
}

// TestLocalPublishReachesWatchers pins the local fast-path contract: every
// worker event — create, update, and delete — is on an active watcher's
// channel by the time the write call returns, carrying the committed state.
// Each read is non-blocking, so it can only be satisfied by the commit-time
// publish; the poller needs at least one outboxPollInterval tick.
func TestLocalPublishReachesWatchers(t *testing.T) {
	requirePool(t)
	ctx := context.Background()

	p, err := Connect(ctx, testConnectConfig("public"))
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer p.pool.Close()
	defer p.Close()
	clearAll(t, p)

	watch, err := p.WatchWorkers(ctx)
	if err != nil {
		t.Fatalf("WatchWorkers failed: %v", err)
	}
	defer watch.Close()

	// nextEvent takes the next buffered event of type want, skipping outbox
	// copies of earlier writes. It never blocks, so only the commit-time
	// publish can satisfy it: the poller needs at least one tick to run.
	nextEvent := func(what string, want store.WorkerEventType) store.WorkerEvent {
		t.Helper()
		for {
			select {
			case ev, ok := <-watch.Events:
				if !ok {
					t.Fatalf("after %s: watch closed", what)
				}
				if ev.Type == want {
					return ev
				}
			default:
				t.Fatalf("after %s: no %v on the watch channel; the commit-time publish did not reach the watcher", what, want)
				return store.WorkerEvent{}
			}
		}
	}

	created, err := p.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "local-publish-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod",
	})
	if err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}
	ev := nextEvent("create", store.WorkerEventCreated)
	if got, want := ev.Worker.GetMetadata().GetVersion(), created.GetMetadata().GetVersion(); got != want {
		t.Errorf("created event version = %d, want committed version %d", got, want)
	}

	updated, err := p.UpdateWorker(ctx, created.GetMetadata().GetName(), store.PreconditionFrom(created), func(toUpdate *ateapi.Worker) error {
		toUpdate.Labels = map[string]string{"tier": "batch"}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateWorker failed: %v", err)
	}
	ev = nextEvent("update", store.WorkerEventUpdated)
	if got, want := ev.Worker.GetMetadata().GetVersion(), updated.GetMetadata().GetVersion(); got != want {
		t.Errorf("updated event version = %d, want committed version %d", got, want)
	}
	if got := ev.Worker.GetLabels()["tier"]; got != "batch" {
		t.Errorf("updated event carries label tier=%q, want the committed mutation", got)
	}
	// The watcher's copy must be isolated from the caller's returned Worker.
	if ev.Worker == updated {
		t.Error("locally published Worker aliases the caller's returned Worker; it must be a copy")
	}

	if _, err := p.DeleteWorker(ctx, created.GetMetadata().GetName(), store.Precondition{}); err != nil {
		t.Fatalf("DeleteWorker failed: %v", err)
	}
	ev = nextEvent("delete", store.WorkerEventDeleted)
	if ev.Worker.GetMetadata().GetName() != created.GetMetadata().GetName() {
		t.Errorf("deleted event names worker %q, want %q", ev.Worker.GetMetadata().GetName(), created.GetMetadata().GetName())
	}
}

// TestLocalPublishSurvivesWatchClose covers the close race the watcher
// registry exists to prevent: a write publishing concurrently with a watch
// shutting down must not send on a closed channel.
func TestLocalPublishSurvivesWatchClose(t *testing.T) {
	requirePool(t)
	ctx := context.Background()

	p, err := Connect(ctx, testConnectConfig("public"))
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer p.pool.Close()
	defer p.Close()
	clearAll(t, p)

	for i := range 20 {
		watch, err := p.WatchWorkers(ctx)
		if err != nil {
			t.Fatalf("WatchWorkers failed: %v", err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			watch.Close()
		}()
		name := fmt.Sprintf("close-race-worker-%d", i)
		w, err := p.CreateWorker(ctx, &ateapi.Worker{
			Metadata:        &ateapi.ResourceMetadata{Name: name},
			WorkerNamespace: "ns",
			WorkerPool:      "pool",
			WorkerPod:       "pod",
		})
		if err != nil {
			t.Fatalf("CreateWorker failed: %v", err)
		}
		if _, err := p.DeleteWorker(ctx, w.GetMetadata().GetName(), store.Precondition{}); err != nil {
			t.Fatalf("DeleteWorker failed: %v", err)
		}
		<-done
	}
}

// TestPollQueryPlan_WatchPoolStaysOnIndexWithZeroStatsPartitions reproduces
// the production autovacuum_enabled=off state: an empty partition is analyzed
// (relpages=0, reltuples=0) and then receives thousands of rows without
// autoanalyze running. With pollWorkerOutboxPlannerSQL applied via SET LOCAL
// in the read-only poll transaction, pollWorkerOutboxSQL must still plan an
// index-ordered Merge Append rather than falling back to Sort + Seq/Bitmap
// scan, while leaving watchPool's session-level planner settings untouched for
// other queries such as cleanupExpiredLeases.
func TestPollQueryPlan_WatchPoolStaysOnIndexWithZeroStatsPartitions(t *testing.T) {
	requirePool(t)
	ctx := context.Background()

	p, err := Connect(ctx, testConnectConfig("public"))
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer p.pool.Close()
	defer p.Close()
	clearAll(t, p)

	// ANALYZE while every outbox partition is empty stamps relpages=0,
	// reltuples=0, matching freshly rotated autovacuum_enabled=off partitions.
	if _, err := p.pool.Exec(ctx, `ANALYZE worker_outbox`); err != nil {
		t.Fatalf("empty ANALYZE failed: %v", err)
	}
	if _, err := p.pool.Exec(ctx, `INSERT INTO worker_outbox (payload) SELECT 'x'::bytea FROM generate_series(1, 3000)`); err != nil {
		t.Fatalf("seeding un-analyzed outbox rows failed: %v", err)
	}

	conn, err := p.watchPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire on watchPool failed: %v", err)
	}
	defer conn.Release()

	// Exercise the exact single-batch transaction pipeline used by
	// pollWorkerOutbox so EXPLAIN verifies SET LOCAL takes effect within the
	// extended-query batch and reverts on COMMIT.
	b := &pgx.Batch{}
	b.Queue(`BEGIN TRANSACTION READ ONLY`)
	for _, stmt := range pollWorkerOutboxPlannerSQL {
		b.Queue(stmt)
	}
	b.Queue("EXPLAIN "+pollWorkerOutboxSQL, "100", outboxBatch)
	b.Queue(`COMMIT`)
	br := conn.SendBatch(ctx, b)
	if _, err := br.Exec(); err != nil {
		br.Close()
		t.Fatalf("BEGIN in EXPLAIN batch failed: %v", err)
	}
	for _, stmt := range pollWorkerOutboxPlannerSQL {
		if _, err := br.Exec(); err != nil {
			br.Close()
			t.Fatalf("applying %q in EXPLAIN batch failed: %v", stmt, err)
		}
	}
	rows, err := br.Query()
	if err != nil {
		br.Close()
		t.Fatalf("EXPLAIN on watchPool failed: %v", err)
	}
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			rows.Close()
			br.Close()
			t.Fatalf("scanning plan line: %v", err)
		}
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		br.Close()
		t.Fatalf("reading plan rows: %v", err)
	}
	if _, err := br.Exec(); err != nil {
		br.Close()
		t.Fatalf("COMMIT in EXPLAIN batch failed: %v", err)
	}
	if err := br.Close(); err != nil {
		t.Fatalf("closing EXPLAIN batch failed: %v", err)
	}
	conn.Release()
	got := plan.String()
	if !strings.Contains(got, "Merge Append") {
		t.Errorf("poll plan on zero-stats partitions is not Merge Append:\n%s", got)
	}
	if strings.Contains(got, "Seq Scan") || strings.Contains(got, "Bitmap Heap Scan") || strings.Contains(got, "->  Sort") {
		t.Errorf("poll plan fell back to non-index scan or explicit Sort:\n%s", got)
	}

	// Verify SET LOCAL did not leak onto the watchPool session.
	var seqScan, bitmapScan string
	if err := p.watchPool.QueryRow(ctx, `SELECT current_setting('enable_seqscan'), current_setting('enable_bitmapscan')`).Scan(&seqScan, &bitmapScan); err != nil {
		t.Fatalf("checking watchPool planner settings after commit: %v", err)
	}
	if seqScan != "on" || bitmapScan != "on" {
		t.Errorf("watchPool planner settings leaked after poll tx: enable_seqscan=%q enable_bitmapscan=%q, want both on", seqScan, bitmapScan)
	}
}

type pollTraceRecorder struct {
	mu      sync.Mutex
	queries []string
	batches [][]string
}

func (r *pollTraceRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries = nil
	r.batches = nil
}

func (r *pollTraceRecorder) snapshot() (queries []string, batches [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	queries = append([]string(nil), r.queries...)
	for _, b := range r.batches {
		batches = append(batches, append([]string(nil), b...))
	}
	return queries, batches
}

func (r *pollTraceRecorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries = append(r.queries, data.SQL)
	return ctx
}

func (r *pollTraceRecorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *pollTraceRecorder) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	var sqls []string
	for _, q := range data.Batch.QueuedQueries {
		sqls = append(sqls, q.SQL)
	}
	r.batches = append(r.batches, sqls)
	return ctx
}

func (r *pollTraceRecorder) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (r *pollTraceRecorder) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// TestPollWorkerOutbox_SingleBatchAndRollbackCleanup verifies that
// pollWorkerOutbox pipelines BEGIN READ ONLY, SET LOCAL planner guards, both
// queries, and COMMIT in a single SendBatch (1 RTT in steady state), rolls back
// cleanly on mid-batch server errors so the connection stays reusable and idle,
// and closes the connection if rollback fails so a poisoned connection never
// returns to watchPool.
func TestPollWorkerOutbox_SingleBatchAndRollbackCleanup(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	// Dedicated 1-connection watchPool with a tracer so every round trip and
	// connection reuse/replacement is directly observable.
	cfg, err := pgxpool.ParseConfig(containerDSN)
	if err != nil {
		t.Fatalf("ParseConfig failed: %v", err)
	}
	cfg.MaxConns = 1
	cfg.MinConns = 1
	rec := &pollTraceRecorder{}
	cfg.ConnConfig.Tracer = rec
	watchPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("creating traced watchPool failed: %v", err)
	}
	defer watchPool.Close()

	origWatch := s.watchPool
	s.watchPool = watchPool
	defer func() { s.watchPool = origWatch }()

	if _, err := s.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: "single-batch-worker"},
		WorkerNamespace: "ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod",
	}); err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}

	// Warm statement cache on the single pooled connection.
	if _, _, _, err := s.pollWorkerOutbox(ctx, "0", "0"); err != nil {
		t.Fatalf("warm-up pollWorkerOutbox failed: %v", err)
	}

	var pidBefore int32
	if err := watchPool.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pidBefore); err != nil {
		t.Fatalf("reading backend pid: %v", err)
	}

	// 1. Steady-state poll must use exactly one SendBatch and zero standalone
	// BeginTx/Commit queries, returning the seeded row while keeping session
	// planner settings untouched.
	rec.reset()
	rows, fellBehind, pmStart, err := s.pollWorkerOutbox(ctx, "0", "0")
	if err != nil {
		t.Fatalf("steady-state pollWorkerOutbox failed: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	if fellBehind {
		t.Fatal("fellBehind = true, want false")
	}
	if pmStart == "" {
		t.Fatal("pmStart is empty")
	}
	queries, batches := rec.snapshot()
	if len(queries) != 0 {
		t.Errorf("steady-state poll issued %d standalone queries %q, want 0", len(queries), queries)
	}
	if len(batches) != 1 {
		t.Fatalf("steady-state poll issued %d batches, want 1", len(batches))
	}
	wantBatchLen := 1 + len(pollWorkerOutboxPlannerSQL) + 2 + 1
	if len(batches[0]) != wantBatchLen {
		t.Fatalf("batch len = %d, want %d", len(batches[0]), wantBatchLen)
	}
	if batches[0][0] != "BEGIN TRANSACTION READ ONLY" || batches[0][len(batches[0])-1] != "COMMIT" {
		t.Errorf("batch boundaries = [%q ... %q], want [BEGIN TRANSACTION READ ONLY ... COMMIT]", batches[0][0], batches[0][len(batches[0])-1])
	}

	var pidAfter int32
	var seqScan, bitmapScan string
	if err := watchPool.QueryRow(ctx, `SELECT pg_backend_pid(), current_setting('enable_seqscan'), current_setting('enable_bitmapscan')`).Scan(&pidAfter, &seqScan, &bitmapScan); err != nil {
		t.Fatalf("checking connection state after steady-state poll: %v", err)
	}
	if pidAfter != pidBefore {
		t.Errorf("backend pid changed after steady-state poll: got %d, want %d", pidAfter, pidBefore)
	}
	if seqScan != "on" || bitmapScan != "on" {
		t.Errorf("planner settings leaked after steady-state poll: enable_seqscan=%q enable_bitmapscan=%q", seqScan, bitmapScan)
	}

	// 2. Mid-batch server error: BEGIN + SET LOCAL succeed, then pollWorkerOutboxSQL
	// fails with 22P02 (invalid xid8), so PostgreSQL discards COMMIT up to Sync
	// and leaves the connection in TxStatus 'E'. pollWorkerOutbox must issue
	// ROLLBACK so the same connection returns to the pool idle and clean.
	rec.reset()
	_, _, _, err = s.pollWorkerOutbox(ctx, "not-an-xid", "0")
	if err == nil {
		t.Fatal("expected error for invalid cursorXid, got nil")
	}
	if code := pgErrCode(err); code != "22P02" {
		t.Fatalf("error SQLSTATE = %q (%v), want 22P02", code, err)
	}
	queries, batches = rec.snapshot()
	if len(batches) != 1 {
		t.Errorf("errored poll issued %d batches, want 1", len(batches))
	}
	if len(queries) != 1 || queries[0] != "ROLLBACK" {
		t.Errorf("errored poll recovery queries = %q, want [ROLLBACK]", queries)
	}

	if err := watchPool.QueryRow(ctx, `SELECT pg_backend_pid(), current_setting('enable_seqscan'), current_setting('enable_bitmapscan')`).Scan(&pidAfter, &seqScan, &bitmapScan); err != nil {
		t.Fatalf("checking connection state after errored poll: %v", err)
	}
	if pidAfter != pidBefore {
		t.Errorf("backend pid changed after recoverable error: got %d, want %d", pidAfter, pidBefore)
	}
	if seqScan != "on" || bitmapScan != "on" {
		t.Errorf("planner settings leaked after rolled-back poll: enable_seqscan=%q enable_bitmapscan=%q", seqScan, bitmapScan)
	}
	if rows, _, _, err := s.pollWorkerOutbox(ctx, "0", "0"); err != nil || len(rows) != 1 {
		t.Fatalf("follow-up pollWorkerOutbox after rollback = (%d rows, %v), want (1, nil)", len(rows), err)
	}

	// 3. Rollback failure: if a connection is still inside a transaction and
	// ROLLBACK fails (e.g. context canceled), cleanupPollConn must close it so
	// Release destroys it and a poisoned connection never returns to watchPool.
	conn, err := watchPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	if _, err := conn.Exec(ctx, `BEGIN TRANSACTION READ ONLY`); err != nil {
		conn.Release()
		t.Fatalf("BEGIN failed: %v", err)
	}
	if _, err := conn.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		conn.Release()
		t.Fatalf("SET LOCAL failed: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := cleanupPollConn(canceledCtx, conn.Conn()); err == nil {
		conn.Release()
		t.Fatal("cleanupPollConn with canceled ctx returned nil, want error")
	}
	if !conn.Conn().IsClosed() {
		conn.Release()
		t.Fatal("cleanupPollConn did not close connection after failed ROLLBACK")
	}
	conn.Release()

	if err := watchPool.QueryRow(ctx, `SELECT pg_backend_pid(), current_setting('enable_seqscan'), current_setting('enable_bitmapscan')`).Scan(&pidAfter, &seqScan, &bitmapScan); err != nil {
		t.Fatalf("checking replacement connection after closed rollback: %v", err)
	}
	if pidAfter == pidBefore {
		t.Errorf("pool reused poisoned backend pid %d instead of replacing closed connection", pidAfter)
	}
	if seqScan != "on" || bitmapScan != "on" {
		t.Errorf("replacement connection planner settings = (%q, %q), want (on, on)", seqScan, bitmapScan)
	}
}

// TestCreateWorkerOutboxPartitions_SkipsParentLockWhenPresent verifies that
// steady-state maintenance ticks do not take ACCESS EXCLUSIVE on worker_outbox
// when the lead partitions are already attached.
func TestCreateWorkerOutboxPartitions_SkipsParentLockWhenPresent(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	now, err := s.outboxNow(ctx)
	if err != nil {
		t.Fatalf("outboxNow failed: %v", err)
	}
	if err := s.createWorkerOutboxPartitions(ctx, 0, outboxPartitionLeadTimes(now)...); err != nil {
		t.Fatalf("initial createWorkerOutboxPartitions failed: %v", err)
	}

	// Hold SHARE UPDATE EXCLUSIVE on worker_outbox, which allows writers
	// (ROW EXCLUSIVE) and readers (ACCESS SHARE) but conflicts with
	// ACCESS EXCLUSIVE (CREATE ... PARTITION OF worker_outbox).
	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin blocker failed: %v", err)
	}
	defer blocker.Rollback(ctx) //nolint:errcheck // cleaned up on exit
	if _, err := blocker.Exec(ctx, `LOCK TABLE worker_outbox IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		t.Fatalf("locking worker_outbox failed: %v", err)
	}

	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.createWorkerOutboxPartitions(callCtx, outboxMaintenanceLockTimeout, outboxPartitionLeadTimes(now)...); err != nil {
		t.Fatalf("createWorkerOutboxPartitions attempted parent DDL despite all lead partitions existing: %v", err)
	}
}

// TestCreateWorkerOutboxPartitions_BoundsLockWaitWhenParentBusy verifies that
// when a genuinely new partition must be attached while worker_outbox is held
// in a conflicting mode, SET LOCAL lock_timeout aborts the DDL promptly so it
// cannot queue an indefinite ACCESS EXCLUSIVE lock convoy ahead of writers.
func TestCreateWorkerOutboxPartitions_BoundsLockWaitWhenParentBusy(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	future := time.Now().UTC().Add(24 * time.Hour)
	futureTable := workerOutboxPartitionName(future)
	if _, err := s.pool.Exec(ctx, `DROP TABLE IF EXISTS `+futureTable); err != nil {
		t.Fatalf("dropping pre-existing future partition failed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = s.pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+futureTable)
	})

	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin blocker failed: %v", err)
	}
	defer blocker.Rollback(ctx) //nolint:errcheck // cleaned up on exit
	if _, err := blocker.Exec(ctx, `LOCK TABLE worker_outbox IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		t.Fatalf("locking worker_outbox failed: %v", err)
	}

	start := time.Now()
	err = s.createWorkerOutboxPartitions(ctx, outboxMaintenanceLockTimeout, future)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected lock_timeout error while worker_outbox held a conflicting lock, got nil")
	}
	if !isLockNotAvailable(err) {
		t.Fatalf("error SQLSTATE = %q (%v), want 55P03 (lock_not_available)", pgErrCode(err), err)
	}
	if elapsed > 10*time.Second {
		t.Errorf("lock_timeout took %v, want bounded near %v", elapsed, outboxMaintenanceLockTimeout)
	}
}

// TestCreateWorkerOutboxPartitions_ZeroLockTimeoutWaitsAtBoot verifies that the
// boot path (lockTimeout == 0) waits for a transient conflicting lock instead
// of failing Connect after a short maintenance lock_timeout.
func TestCreateWorkerOutboxPartitions_ZeroLockTimeoutWaitsAtBoot(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()

	future := time.Now().UTC().Add(24 * time.Hour)
	futureTable := workerOutboxPartitionName(future)
	if _, err := s.pool.Exec(ctx, `DROP TABLE IF EXISTS `+futureTable); err != nil {
		t.Fatalf("dropping pre-existing future partition failed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = s.pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+futureTable)
	})

	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin blocker failed: %v", err)
	}
	defer blocker.Rollback(ctx) //nolint:errcheck // cleaned up on exit
	if _, err := blocker.Exec(ctx, `LOCK TABLE worker_outbox IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		t.Fatalf("locking worker_outbox failed: %v", err)
	}

	// Verify the maintenance timeout fails fast under this blocker.
	const shortTimeout = 150 * time.Millisecond
	if err := s.createWorkerOutboxPartitions(ctx, shortTimeout, future); !isLockNotAvailable(err) {
		t.Fatalf("bounded create error = %v, want 55P03", err)
	}

	// Now run the boot path (lockTimeout == 0) while the blocker holds the lock
	// longer than shortTimeout, then release and confirm creation succeeds.
	done := make(chan error, 1)
	go func() {
		done <- s.createWorkerOutboxPartitions(ctx, 0, future)
	}()
	select {
	case err := <-done:
		t.Fatalf("boot create returned early while parent lock was held: %v", err)
	case <-time.After(3 * shortTimeout):
	}
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatalf("releasing blocker failed: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("boot create failed after blocker released: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for boot create after blocker released")
	}
}

// TestMaintainWorkerOutboxPartitions_ContinuesAndCountsOnLockTimeout verifies
// that a 55P03 lock timeout during partition creation does not skip stray
// cleanup or retention attempts, tracks consecutive timeouts, preserves the
// retention timeout streak across unelected ticks, and resets counters once an
// elected pass succeeds.
func TestMaintainWorkerOutboxPartitions_ContinuesAndCountsOnLockTimeout(t *testing.T) {
	s := setupPostgresPersistence(t)
	s.outboxLockTimeout = 150 * time.Millisecond
	ctx := context.Background()

	now, err := s.outboxNow(ctx)
	if err != nil {
		t.Fatalf("outboxNow failed: %v", err)
	}
	// Create an expired partition so retention has real work to attempt.
	expired := now.Add(-2 * time.Hour)
	if err := s.createWorkerOutboxPartitions(ctx, 0, expired); err != nil {
		t.Fatalf("creating expired partition failed: %v", err)
	}
	// Drop the furthest lead partition so creation must attempt parent DDL.
	leadTimes := outboxPartitionLeadTimes(now)
	missingLead := leadTimes[len(leadTimes)-1]
	if _, err := s.pool.Exec(ctx, `DROP TABLE IF EXISTS `+workerOutboxPartitionName(missingLead)); err != nil {
		t.Fatalf("dropping lead partition failed: %v", err)
	}
	// Seed a stray in worker_outbox_default (outside all ranged partitions).
	if _, err := s.pool.Exec(ctx, `INSERT INTO worker_outbox (payload, created_at) VALUES ($1, now() - interval '1 day')`, []byte("stray")); err != nil {
		t.Fatalf("inserting stray row failed: %v", err)
	}

	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin blocker failed: %v", err)
	}
	defer blocker.Rollback(ctx) //nolint:errcheck // cleaned up on exit
	// Lock ONLY the parent table so CREATE ... PARTITION OF and DROP TABLE
	// conflict (55P03), while retireStrayedOutboxDefault (which locks only
	// worker_outbox_default) remains unblocked.
	if _, err := blocker.Exec(ctx, `LOCK TABLE ONLY worker_outbox IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		t.Fatalf("locking worker_outbox failed: %v", err)
	}

	// Run two passes while worker_outbox is busy: creation and retention hit
	// 55P03 and increment consecutive counters, while stray cleanup (which only
	// locks worker_outbox_default) still runs and clears the stray row.
	for want := int64(1); want <= 2; want++ {
		if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
			t.Fatalf("pass %d returned unexpected error on lock_timeout: %v", want, err)
		}
		if got := s.outboxCreateLockTimeouts.Load(); got != want {
			t.Errorf("pass %d outboxCreateLockTimeouts = %d, want %d", want, got, want)
		}
		if got := s.outboxDropLockTimeouts.Load(); got != want {
			t.Errorf("pass %d outboxDropLockTimeouts = %d, want %d", want, got, want)
		}
	}

	var strays bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_outbox_default)`).Scan(&strays); err != nil {
		t.Fatalf("checking DEFAULT partition: %v", err)
	}
	if strays {
		t.Fatal("stray row in worker_outbox_default was not cleaned up after creation lock_timeout")
	}

	// Release the parent table blocker, then hold the maintenance advisory lock
	// to simulate another replica holding election. Creation is unelected so it
	// succeeds and resets its counter, while unelected retention skips without
	// clearing outboxDropLockTimeouts.
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatalf("releasing blocker failed: %v", err)
	}
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin holder failed: %v", err)
	}
	defer holder.Rollback(ctx) //nolint:errcheck // released below
	if _, err := holder.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext(current_database() || ':' || $1))`, outboxMaintenanceLockKey); err != nil {
		t.Fatalf("taking maintenance lock failed: %v", err)
	}
	if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
		t.Fatalf("unelected pass failed: %v", err)
	}
	if got := s.outboxCreateLockTimeouts.Load(); got != 0 {
		t.Errorf("outboxCreateLockTimeouts after unelected pass = %d, want 0", got)
	}
	if got := s.outboxDropLockTimeouts.Load(); got != 2 {
		t.Errorf("outboxDropLockTimeouts after unelected pass = %d, want 2", got)
	}

	// Release the advisory lock and run one more pass: retention wins election,
	// drops the expired partition, and resets outboxDropLockTimeouts.
	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("releasing maintenance lock failed: %v", err)
	}
	if err := s.maintainWorkerOutboxPartitions(ctx); err != nil {
		t.Fatalf("recovery pass failed: %v", err)
	}
	if got := s.outboxCreateLockTimeouts.Load(); got != 0 {
		t.Errorf("outboxCreateLockTimeouts after recovery = %d, want 0", got)
	}
	if got := s.outboxDropLockTimeouts.Load(); got != 0 {
		t.Errorf("outboxDropLockTimeouts after recovery = %d, want 0", got)
	}
	var leadExists, expiredExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL, to_regclass($2) IS NOT NULL`,
		workerOutboxPartitionName(missingLead), workerOutboxPartitionName(expired)).Scan(&leadExists, &expiredExists); err != nil {
		t.Fatalf("checking partition end state: %v", err)
	}
	if !leadExists {
		t.Errorf("missing lead partition %s was not created on recovery pass", workerOutboxPartitionName(missingLead))
	}
	if expiredExists {
		t.Errorf("expired partition %s was not dropped on recovery pass", workerOutboxPartitionName(expired))
	}
}
