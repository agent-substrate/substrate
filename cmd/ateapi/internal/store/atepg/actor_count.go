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

// Actor counts never read the whole actors table, which does not scale to a
// billion rows. RESUMING, RUNNING and SUSPENDING are counted from the actors
// that hold a worker, read by primary key. The total and the states an actor
// is rarely in (CRASHED, DELETING, REVERTING) are kept in actor_counts by the
// same statement that writes the actor, so they commit or roll back together.
// SUSPENDED is what remains. The suspend and resume path never writes
// actor_counts.
//
// actor_counts has actorCountShards rows per template, and a write picks one
// by the actor's uid, so many writes at once rarely wait for the same row.
// Only the sum over the rows means anything.
//
// The first count of an install reads every actor once, in batches in key
// order, and actor_count_sweep keeps the last key it counted. A write moves
// the counts only for actors the sweep has passed, and the sweep counts the
// rest as it finds them. A batch holds the sweep lock exclusively and every
// counted write holds it shared, so a batch never reads an actor a write has
// changed but not committed, and every actor is counted exactly once. The
// sweep starts only when no replica older than the counts can write actors,
// since such a replica would change actors the sweep has passed without
// moving the counts. Writers stop taking the lock once they see the sweep is
// done.

import (
	"cmp"
	"context"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
)

const (
	actorCountShards = 256

	// actorCountsApplicationName marks the connections of replicas that keep
	// the counts, so the sweep can tell when older replicas are gone. Every
	// later version must keep it.
	actorCountsApplicationName = "ateapi/actor-counts"

	// PostgreSQL queues a new shared lock behind a waiting exclusive one, so
	// while a batch waits for its lock every counted write waits too. These
	// bound how long a batch may wait and hold it: a writer stuck in its
	// transaction then delays the others by at most the lock timeout, and a
	// batch whose leader hangs is ended by the server.
	actorCountSweepTimeouts = `SELECT set_config('lock_timeout', '500ms', true),
		set_config('statement_timeout', '10s', true),
		set_config('idle_in_transaction_session_timeout', '10s', true)`

	actorCountSweepLock       = `SELECT pg_advisory_xact_lock(hashtextextended('agent-substrate:actor-count-sweep:' || current_schema(), 0))`
	actorCountSweepLockShared = `SELECT pg_advisory_xact_lock_shared(hashtextextended('agent-substrate:actor-count-sweep:' || current_schema(), 0))`
)

// actorCountDelta is how one write changes the counts of one template.
type actorCountDelta struct {
	total, crashed, deleting, reverting int64
}

// addState starts counting an actor in state when sign is 1, and stops when
// it is -1. Only the states actor_counts tracks change anything.
func (d *actorCountDelta) addState(state ateapi.ActorState, sign int64) {
	switch state {
	case ateapi.ActorState_ACTOR_STATE_CRASHED:
		d.crashed += sign
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		d.deleting += sign
	case ateapi.ActorState_ACTOR_STATE_REVERTING:
		d.reverting += sign
	}
}

// actorCountChange is how one write changes actor_counts. It names two
// templates when the write moves an actor from one template to another.
type actorCountChange map[resources.ActorTemplateRef]actorCountDelta

// add counts a in when sign is 1 and out when it is -1. a is read now, so an
// update adds the stored actor before it changes it.
func (c actorCountChange) add(a *ateapi.Actor, sign int64) {
	t := resources.ActorTemplateRefFromObjectRef(a.GetActorTemplate())
	d := c[t]
	d.total += sign
	d.addState(a.GetStatus().GetState(), sign)
	if d == (actorCountDelta{}) {
		delete(c, t)
		return
	}
	c[t] = d
}

func (c actorCountChange) changes() bool { return len(c) > 0 }

func actorCountShard(uid string) int16 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(uid))
	return int16(h.Sum32() % actorCountShards)
}

func compareTemplates(a, b resources.ActorTemplateRef) int {
	return cmp.Or(strings.Compare(a.Atespace, b.Atespace), strings.Compare(a.Name, b.Name))
}

// actorCountRows appends the counter rows of change in shard to args and
// returns them as a VALUES list, in template order, so two writes that touch
// the same rows lock them in the same order.
func actorCountRows(args []any, shard int16, change actorCountChange) (string, []any) {
	var values []string
	for _, t := range slices.SortedFunc(maps.Keys(change), compareTemplates) {
		d := change[t]
		n := len(args)
		values = append(values, fmt.Sprintf("($%d::text, $%d::text, $%d::smallint, $%d::bigint, $%d::bigint, $%d::bigint, $%d::bigint)",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7))
		args = append(args, t.Atespace, t.Name, shard, d.total, d.crashed, d.deleting, d.reverting)
	}
	return strings.Join(values, ", "), args
}

const (
	actorCountInsert = `INSERT INTO actor_counts AS c (template_atespace, template_name, shard, total, crashed, deleting, reverting)`
	actorCountUpsert = `
		ON CONFLICT (template_atespace, template_name, shard) DO UPDATE SET
			total = c.total + EXCLUDED.total,
			crashed = c.crashed + EXCLUDED.crashed,
			deleting = c.deleting + EXCLUDED.deleting,
			reverting = c.reverting + EXCLUDED.reverting`
)

// withActorCounts wraps write, a statement that writes the actor ref, so the
// same statement applies change in the shard of uid. The statement returns
// how many actor rows it wrote and whether the first sweep is done. The
// counts move only if the actor row did and the sweep has passed ref; until
// then the sweep counts the actor as it finds it. The counter rows are the
// last rows the transaction locks, so the counts add no lock cycle.
func withActorCounts(write string, args []any, ref resources.ActorRef, uid string, change actorCountChange) (string, []any) {
	values, args := actorCountRows(args, actorCountShard(uid), change)
	n := len(args)
	args = append(args, ref.Atespace, ref.Name)
	sql := fmt.Sprintf(`
		WITH w AS (%s RETURNING 1),
		counted AS (
			%s
			SELECT * FROM (VALUES %s) AS v
			WHERE EXISTS (SELECT 1 FROM w) AND (
				SELECT done OR ($%d::text, $%d::text) <= (cursor_atespace, cursor_name)
				FROM actor_count_sweep)
			ORDER BY 1, 2
			%s
			RETURNING 1)
		SELECT (SELECT count(*) FROM w), (SELECT done FROM actor_count_sweep)`,
		write, actorCountInsert, values, n+1, n+2, actorCountUpsert)
	return sql, args
}

// execCounted runs a statement built by withActorCounts through q, the pool
// or a transaction, and returns how many actor rows it wrote.
func execCounted(ctx context.Context, q querier, countsSwept *atomic.Bool, sql string, args []any) (int64, error) {
	if countsSwept.Load() {
		return queryCounted(ctx, q, countsSwept, sql, args)
	}
	tx, inTx := q.(pgx.Tx)
	if !inTx {
		pool, ok := q.(*pgxpool.Pool)
		if !ok {
			return 0, fmt.Errorf("counted actor write through unexpected querier %T", q)
		}
		var err error
		if tx, err = pool.Begin(ctx); err != nil {
			return 0, fmt.Errorf("beginning counted actor write: %w", err)
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed
	}
	if _, err := tx.Exec(ctx, actorCountSweepLockShared); err != nil {
		return 0, fmt.Errorf("taking the actor count sweep lock: %w", err)
	}
	written, err := queryCounted(ctx, tx, countsSwept, sql, args)
	if err != nil || inTx {
		return written, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("committing counted actor write: %w", err)
	}
	return written, nil
}

func queryCounted(ctx context.Context, q querier, countsSwept *atomic.Bool, sql string, args []any) (int64, error) {
	var written int64
	var done bool
	if err := q.QueryRow(ctx, sql, args...).Scan(&written, &done); err != nil {
		return 0, err
	}
	if done {
		countsSwept.Store(true)
	}
	return written, nil
}

// addActorCounts adds change to shard 0. Only the sweep calls it, while it
// holds the sweep lock, so no write waits for these rows.
func addActorCounts(ctx context.Context, tx pgx.Tx, change actorCountChange) error {
	if !change.changes() {
		return nil
	}
	values, args := actorCountRows(nil, 0, change)
	_, err := tx.Exec(ctx, actorCountInsert+` SELECT * FROM (VALUES `+values+`) AS v ORDER BY 1, 2`+actorCountUpsert, args...)
	return err
}

// SweepActorCounts reads the next batch of at most limit actors into the
// counts.
func (p *Persistence) SweepActorCounts(ctx context.Context, limit int) (store.ActorCountSweep, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("beginning actor count sweep: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed
	if _, err := tx.Exec(ctx, actorCountSweepTimeouts); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("bounding the actor count sweep: %w", err)
	}
	if _, err := tx.Exec(ctx, actorCountSweepLock); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("taking the actor count sweep lock: %w", err)
	}
	var sweep store.ActorCountSweep
	var cursorAtespace, cursorName *string
	if err := tx.QueryRow(ctx, `SELECT done, counted, cursor_atespace, cursor_name FROM actor_count_sweep`).Scan(&sweep.Done, &sweep.Counted, &cursorAtespace, &cursorName); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("reading the actor count sweep: %w", err)
	}
	if sweep.Done {
		p.countsSwept.Store(true)
		return sweep, nil
	}
	if p.checkOlderReplicas {
		// The pool logs in as one user and then switches role with SET ROLE.
		// The role cannot see most columns of the login's other sessions,
		// backend_type and client_addr among them, so match on the login
		// (session_user) and only read what stays visible.
		var older string
		if err := tx.QueryRow(ctx, `
			SELECT coalesce(string_agg(coalesce(nullif(application_name, ''), 'unnamed') || ' (pid ' || pid || ')', ', ' ORDER BY pid), '')
			FROM pg_stat_activity
			WHERE usename = session_user AND datname = current_database()
				AND application_name IS DISTINCT FROM $1
				AND pid <> pg_backend_pid()`, actorCountsApplicationName).Scan(&older); err != nil {
			return store.ActorCountSweep{}, fmt.Errorf("looking for replicas that do not keep actor counts: %w", err)
		}
		if older != "" {
			return sweep, fmt.Errorf("%w: connected as %s", store.ErrActorCountSweepBlocked, older)
		}
	}

	var rows pgx.Rows
	if cursorAtespace == nil {
		rows, err = tx.Query(ctx, `SELECT atespace, name, proto FROM actors ORDER BY atespace, name LIMIT $1`, limit)
	} else {
		rows, err = tx.Query(ctx, `
			SELECT atespace, name, proto FROM actors
			WHERE (atespace, name) > ($1, $2)
			ORDER BY atespace, name
			LIMIT $3`, *cursorAtespace, *cursorName, limit)
	}
	if err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("reading actors to count: %w", err)
	}
	defer rows.Close()
	change := actorCountChange{}
	var read int64
	var atespace, name string
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&atespace, &name, &b); err != nil {
			return store.ActorCountSweep{}, fmt.Errorf("scanning actor to count: %w", err)
		}
		a := &ateapi.Actor{}
		if err := unmarshalRow(b, a, "actor", atespace, name); err != nil {
			return store.ActorCountSweep{}, err
		}
		change.add(a, 1)
		read++
	}
	if err := rows.Err(); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("reading actors to count: %w", err)
	}
	if err := addActorCounts(ctx, tx, change); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("adding swept actor counts: %w", err)
	}
	if read > 0 {
		cursorAtespace, cursorName = &atespace, &name
	}
	sweep.Done = read < int64(limit)
	sweep.Counted += read
	if _, err := tx.Exec(ctx, `UPDATE actor_count_sweep SET done = $1, counted = $2, cursor_atespace = $3, cursor_name = $4`,
		sweep.Done, sweep.Counted, cursorAtespace, cursorName); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("moving the actor count sweep: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return store.ActorCountSweep{}, fmt.Errorf("committing actor count sweep: %w", err)
	}
	if sweep.Done {
		p.countsSwept.Store(true)
	}
	return sweep, nil
}

// CountActors counts actors by template and state in one snapshot.
func (p *Persistence) CountActors(ctx context.Context) (store.ActorCounts, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return store.ActorCounts{}, fmt.Errorf("beginning actor count: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // read only
	return countActors(ctx, tx)
}

var actorStates = []ateapi.ActorState{
	ateapi.ActorState_ACTOR_STATE_RESUMING,
	ateapi.ActorState_ACTOR_STATE_RUNNING,
	ateapi.ActorState_ACTOR_STATE_SUSPENDING,
	ateapi.ActorState_ACTOR_STATE_SUSPENDED,
	ateapi.ActorState_ACTOR_STATE_CRASHED,
	ateapi.ActorState_ACTOR_STATE_DELETING,
	ateapi.ActorState_ACTOR_STATE_REVERTING,
}

// countActors reads the counts inside tx, which must be a REPEATABLE READ
// transaction so every part sees the same snapshot.
//
// An actor enters RESUMING only when it is bound, and every release moves it
// out of RESUMING, RUNNING and SUSPENDING, so an actor in one of those states
// always holds a worker. One that did not would be counted as SUSPENDED.
func countActors(ctx context.Context, tx pgx.Tx) (store.ActorCounts, error) {
	var swept bool
	if err := tx.QueryRow(ctx, `SELECT done FROM actor_count_sweep`).Scan(&swept); err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading the actor count sweep: %w", err)
	}
	if !swept {
		return store.ActorCounts{}, store.ErrActorCountsNotReady
	}

	kept := map[resources.ActorTemplateRef]actorCountDelta{}
	rows, err := tx.Query(ctx, `
		SELECT template_atespace, template_name, sum(total), sum(crashed), sum(deleting), sum(reverting)
		FROM actor_counts
		GROUP BY template_atespace, template_name`)
	if err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading actor counts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t resources.ActorTemplateRef
		var d actorCountDelta
		if err := rows.Scan(&t.Atespace, &t.Name, &d.total, &d.crashed, &d.deleting, &d.reverting); err != nil {
			return store.ActorCounts{}, fmt.Errorf("scanning actor counts: %w", err)
		}
		kept[t] = d
	}
	if err := rows.Err(); err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading actor counts: %w", err)
	}

	// The assignment names the actor, so the actors are read by primary key.
	rows, err = tx.Query(ctx, `SELECT proto FROM worker_assignments`)
	if err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading worker assignments: %w", err)
	}
	defer rows.Close()
	var atespaces, names []string
	assignedUIDs := map[string]bool{}
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return store.ActorCounts{}, fmt.Errorf("scanning worker assignment: %w", err)
		}
		a := &ateapi.ActorAssignment{}
		if err := unmarshalStored(b, a); err != nil {
			return store.ActorCounts{}, fmt.Errorf("unmarshaling worker assignment: %w", err)
		}
		atespaces = append(atespaces, a.GetActor().GetAtespace())
		names = append(names, a.GetActor().GetName())
		assignedUIDs[a.GetActorUid()] = true
	}
	if err := rows.Err(); err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading worker assignments: %w", err)
	}

	hot := map[store.ActorCountKey]int64{}
	holding := map[resources.ActorTemplateRef]int64{}
	rows, err = tx.Query(ctx, `
		SELECT a.proto FROM unnest($1::text[], $2::text[]) AS r(atespace, name)
		JOIN actors a USING (atespace, name)`, atespaces, names)
	if err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading actors that hold a worker: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return store.ActorCounts{}, fmt.Errorf("scanning actor: %w", err)
		}
		actor := &ateapi.Actor{}
		if err := unmarshalStored(b, actor); err != nil {
			return store.ActorCounts{}, fmt.Errorf("unmarshaling actor: %w", err)
		}
		// A recreated actor with the same name is not the one assigned.
		if !assignedUIDs[actor.GetMetadata().GetUid()] {
			continue
		}
		switch st := actor.GetStatus().GetState(); st {
		case ateapi.ActorState_ACTOR_STATE_RESUMING, ateapi.ActorState_ACTOR_STATE_RUNNING, ateapi.ActorState_ACTOR_STATE_SUSPENDING:
			t := resources.ActorTemplateRefFromObjectRef(actor.GetActorTemplate())
			hot[store.ActorCountKey{Template: t, State: st}]++
			holding[t]++
		}
	}
	if err := rows.Err(); err != nil {
		return store.ActorCounts{}, fmt.Errorf("reading actors that hold a worker: %w", err)
	}

	counts := map[store.ActorCountKey]int64{}
	for t, d := range kept {
		// Rows stay behind for a template whose actors are all gone.
		if d.total == 0 {
			continue
		}
		for _, st := range actorStates {
			key := store.ActorCountKey{Template: t, State: st}
			switch st {
			case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
				counts[key] = d.total - holding[t] - d.crashed - d.deleting - d.reverting
			case ateapi.ActorState_ACTOR_STATE_CRASHED:
				counts[key] = d.crashed
			case ateapi.ActorState_ACTOR_STATE_DELETING:
				counts[key] = d.deleting
			case ateapi.ActorState_ACTOR_STATE_REVERTING:
				counts[key] = d.reverting
			default:
				counts[key] = hot[key]
			}
		}
	}
	return store.ActorCounts{Counts: counts}, nil
}
