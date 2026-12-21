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
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
)

var countTemplates = []resources.ActorTemplateRef{
	{Atespace: "default", Name: "template-a"},
	{Atespace: "default", Name: "template-b"},
}

func TestActorCountChange(t *testing.T) {
	const (
		suspended = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		resuming  = ateapi.ActorState_ACTOR_STATE_RESUMING
		running   = ateapi.ActorState_ACTOR_STATE_RUNNING
		crashed   = ateapi.ActorState_ACTOR_STATE_CRASHED
		deleting  = ateapi.ActorState_ACTOR_STATE_DELETING
		reverting = ateapi.ActorState_ACTOR_STATE_REVERTING
	)
	a, b := countTemplates[0], countTemplates[1]
	actor := func(t resources.ActorTemplateRef, st ateapi.ActorState) *ateapi.Actor {
		return &ateapi.Actor{ActorTemplate: t.ToObjectRef(), Status: &ateapi.ActorStatus{State: st}}
	}
	type side struct {
		template resources.ActorTemplateRef
		state    ateapi.ActorState
	}
	tests := []struct {
		name     string
		from, to *side
		want     actorCountChange
	}{
		{"create", nil, &side{a, suspended}, actorCountChange{a: {total: 1}}},
		{"delete a deleting actor", &side{a, deleting}, nil, actorCountChange{a: {total: -1, deleting: -1}}},
		{"resume leaves the counts alone", &side{a, suspended}, &side{a, resuming}, actorCountChange{}},
		{"run leaves the counts alone", &side{a, resuming}, &side{a, running}, actorCountChange{}},
		{"crash", &side{a, running}, &side{a, crashed}, actorCountChange{a: {crashed: 1}}},
		{"revert a crashed actor", &side{a, crashed}, &side{a, reverting}, actorCountChange{a: {crashed: -1, reverting: 1}}},
		{"finish a revert", &side{a, reverting}, &side{a, suspended}, actorCountChange{a: {reverting: -1}}},
		{"write that keeps a counted state", &side{a, deleting}, &side{a, deleting}, actorCountChange{}},
		{"move a running actor to another template", &side{a, running}, &side{b, running}, actorCountChange{a: {total: -1}, b: {total: 1}}},
		{"move a crashed actor to another template", &side{a, crashed}, &side{b, crashed}, actorCountChange{a: {total: -1, crashed: -1}, b: {total: 1, crashed: 1}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := actorCountChange{}
			if tt.from != nil {
				got.add(actor(tt.from.template, tt.from.state), -1)
			}
			if tt.to != nil {
				got.add(actor(tt.to.template, tt.to.state), 1)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("change = %+v, want %+v", got, tt.want)
			}
			for k, d := range tt.want {
				if got[k] != d {
					t.Errorf("change[%v] = %+v, want %+v", k, got[k], d)
				}
			}
		})
	}
}

// TestCountActors_SuspendResumeLeavesCountsAlone checks that a full suspend
// and resume cycle writes no actor_counts row: the row versions stay the same.
func TestCountActors_SuspendResumeLeavesCountsAlone(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	h := newCountHarness(t, s, 1, 1, true)
	ref := h.refs[0]

	rowVersions := func() string {
		var v string
		if err := s.pool.QueryRow(ctx, `
			SELECT coalesce(string_agg(template_name || '/' || shard || ':' || xmin::text, ',' ORDER BY template_name, shard), '')
			FROM actor_counts`).Scan(&v); err != nil {
			t.Fatalf("reading actor_counts row versions: %v", err)
		}
		return v
	}
	before := rowVersions()
	if before == "" {
		t.Fatal("actor_counts is empty after creating an actor")
	}
	for _, op := range []countOp{opBind, opRun, opMarkSuspending, opRelease} {
		if err := h.apply(ctx, ref, op); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
	}
	if after := rowVersions(); after != before {
		t.Errorf("actor_counts rows changed during suspend and resume: %s -> %s", before, after)
	}
	h.assertExact(ctx, t)
}

// TestCountActors_ExactUnderConcurrentWorkflows drives the transitions the
// workflows make, from many goroutines on a few hot actors so writes conflict
// and roll back, and checks CountActors against a full count of the actors
// table taken in the same snapshot, while the writes run and after.
func TestCountActors_ExactUnderConcurrentWorkflows(t *testing.T) {
	if testing.Short() {
		t.Skip("concurrency test")
	}
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	const (
		actors   = 24
		writers  = 16
		duration = 3 * time.Second
	)
	h := newCountHarness(t, s, actors, 4, true)

	runCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	var applied [opCount]atomic.Int64
	var conflicts, checks atomic.Int64
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 796))
			for runCtx.Err() == nil {
				ref := h.refs[r.IntN(len(h.refs))]
				op, err := h.step(ctx, ref, r)
				switch {
				case err == nil:
					applied[op].Add(1)
				case expectedCountRace(err):
					conflicts.Add(1)
				default:
					t.Errorf("%s on %s: %v", op, ref, err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for runCtx.Err() == nil {
			h.assertExact(ctx, t)
			checks.Add(1)
		}
	})
	wg.Wait()
	h.assertExact(ctx, t)

	var ops []string
	for op := range opCount {
		ops = append(ops, fmt.Sprintf("%s=%d", op, applied[op].Load()))
	}
	t.Logf("applied %v, conflicts %d, snapshot checks %d", ops, conflicts.Load(), checks.Load())
	for op := range opCount {
		if applied[op].Load() == 0 {
			t.Errorf("%s never succeeded, so the run did not cover it", op)
		}
	}
	if conflicts.Load() == 0 || checks.Load() < 5 {
		t.Errorf("conflicts=%d checks=%d: the run did not exercise contention", conflicts.Load(), checks.Load())
	}

	// The comparison must catch a count that is off by one.
	if _, err := s.pool.Exec(ctx, `UPDATE actor_counts SET crashed = crashed + 1 WHERE (template_atespace, template_name, shard) = (SELECT template_atespace, template_name, shard FROM actor_counts LIMIT 1)`); err != nil {
		t.Fatal(err)
	}
	if err := h.compare(ctx); err == nil {
		t.Error("a drift of one was not detected")
	}
}

type countOp int

const (
	opCreate countOp = iota
	opBind
	opRun
	opMarkSuspending
	opRelease
	opCrash
	opRevert
	opMarkDeleting
	opDelete
	opChangeTemplate
	opCount
)

func (o countOp) String() string {
	return [...]string{"create", "bind", "run", "mark suspending", "release", "crash", "revert", "mark deleting", "delete", "change template"}[o]
}

type countHarness struct {
	s         *Persistence
	refs      []resources.ActorRef
	workers   []string
	templates []resources.ActorTemplateRef
}

const countAtespace = "count-team"

func finishSweep(t *testing.T, s *Persistence) {
	t.Helper()
	for {
		sweep, err := s.SweepActorCounts(context.Background(), 100)
		if err != nil {
			t.Fatalf("SweepActorCounts: %v", err)
		}
		if sweep.Done {
			return
		}
	}
}

// The first sweep counts actors that existed before the counts did, while
// the workflows keep moving them. Every actor must end up counted once:
// by the sweep if no write reached it first, or by the write's change if
// the sweep had already passed it.
func TestCountActors_ExactWhileFirstSweepRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("concurrency test")
	}
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	const (
		actors     = 300
		writers    = 16
		batch      = 7
		afterSweep = time.Second
	)
	h := newCountHarness(t, s, actors, 4, false)

	runWriters := func(stop func() bool) (applied, conflicts int64) {
		var a, c atomic.Int64
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(uint64(w), 1796))
				for !stop() {
					ref := h.refs[r.IntN(len(h.refs))]
					op, err := h.step(ctx, ref, r)
					switch {
					case err == nil:
						a.Add(1)
					case expectedCountRace(err):
						c.Add(1)
					default:
						t.Errorf("%s on %s: %v", op, ref, err)
						return
					}
				}
			})
		}
		wg.Wait()
		return a.Load(), c.Load()
	}

	// Spread the actors over every state before the sweep starts.
	warmUp := time.Now().Add(300 * time.Millisecond)
	runWriters(func() bool { return time.Now().After(warmUp) })
	if _, err := s.CountActors(ctx); !errors.Is(err, store.ErrActorCountsNotReady) {
		t.Fatalf("CountActors before the sweep: got %v, want ErrActorCountsNotReady", err)
	}

	var sweepDone atomic.Bool
	var batches, appliedDuringSweep atomic.Int64
	var stopAt atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		// Between batches, wait until the writers have taken writers more
		// steps, so every batch overlaps writes however fast the machine is.
		seen := appliedDuringSweep.Load()
		for {
			sweep, err := s.SweepActorCounts(ctx, batch)
			done := sweep.Done
			if err != nil {
				t.Errorf("SweepActorCounts: %v", err)
				stopAt.Store(time.Now().UnixNano())
				return
			}
			batches.Add(1)
			if done {
				sweepDone.Store(true)
				stopAt.Store(time.Now().Add(afterSweep).UnixNano())
				return
			}
			deadline := time.Now().Add(10 * time.Second)
			for appliedDuringSweep.Load() < seen+writers && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			seen = appliedDuringSweep.Load()
		}
	})
	var applied, conflicts int64
	wg.Go(func() {
		applied, conflicts = runWriters(func() bool {
			if !sweepDone.Load() {
				appliedDuringSweep.Add(1)
			}
			at := stopAt.Load()
			return at != 0 && time.Now().UnixNano() > at
		})
	})
	wg.Wait()
	h.assertExact(ctx, t)

	t.Logf("sweep batches %d, writes applied %d (iterations during the sweep %d), conflicts %d", batches.Load(), applied, appliedDuringSweep.Load(), conflicts)
	// Writers delete some actors before the sweep reaches them, so this is
	// less than actors/batch.
	if batches.Load() < 10 {
		t.Errorf("the sweep took only %d batches, so it barely overlapped the writers", batches.Load())
	}
	if appliedDuringSweep.Load() < int64(writers*(batches.Load()-1)) || conflicts == 0 {
		t.Errorf("writes during the sweep=%d conflicts=%d: the run did not overlap the sweep with contention", appliedDuringSweep.Load(), conflicts)
	}
	if !s.countsSwept.Load() {
		t.Error("the store never noticed the sweep was done")
	}
}

// TestSweepActorCounts_WaitsForOlderReplicas checks that the first count does
// not start while a session without the actor counts marker, as an older
// replica opens, can write actors. It connects the way production does: a
// login user that switches to a role with SET ROLE, which hides most of
// pg_stat_activity from the sweep.
func TestSweepActorCounts_WaitsForOlderReplicas(t *testing.T) {
	admin := requirePool(t)
	ctx := t.Context()
	const (
		schema       = "count-gate-test"
		runtimeRole  = "count_gate_runtime"
		ddlRole      = "count_gate_ddl"
		runtimeLogin = "count_gate_runtime_login"
		ddlLogin     = "count_gate_ddl_login"
		password     = "test-password"
		older        = "ateapi-before-counts"
	)
	id := func(s string) string { return pgx.Identifier{s}.Sanitize() }
	// DROP OWNED also drops the grants and default privileges that would
	// otherwise keep the roles from being dropped.
	cleanup := fmt.Sprintf(`
		DROP SCHEMA IF EXISTS %[1]s CASCADE;
		DO $$ DECLARE r text; BEGIN
			FOREACH r IN ARRAY ARRAY['%[2]s', '%[3]s', '%[4]s', '%[5]s'] LOOP
				IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
					EXECUTE format('DROP OWNED BY %%I', r);
				END IF;
			END LOOP;
		END $$;
		DROP ROLE IF EXISTS %[4]s;
		DROP ROLE IF EXISTS %[5]s;
		DROP ROLE IF EXISTS %[2]s;
		DROP ROLE IF EXISTS %[3]s`,
		id(schema), runtimeRole, ddlRole, runtimeLogin, ddlLogin)
	if _, err := admin.Exec(ctx, cleanup+fmt.Sprintf(`;
		CREATE ROLE %[2]s NOLOGIN;
		CREATE ROLE %[3]s NOLOGIN;
		CREATE ROLE %[4]s LOGIN PASSWORD '%[6]s' IN ROLE %[2]s;
		CREATE ROLE %[5]s LOGIN PASSWORD '%[6]s' IN ROLE %[3]s;
		GRANT CREATE ON DATABASE atepg TO %[3]s;
		CREATE SCHEMA %[1]s AUTHORIZATION %[3]s;
		GRANT USAGE ON SCHEMA %[1]s TO %[2]s;
		ALTER DEFAULT PRIVILEGES FOR ROLE %[3]s IN SCHEMA %[1]s
			GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %[2]s`,
		id(schema), id(runtimeRole), id(ddlRole), id(runtimeLogin), id(ddlLogin), password)); err != nil {
		t.Fatalf("creating roles: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), cleanup) })

	dsn := func(login string) string {
		d := strings.Replace(containerDSN, "://atepg:atepg@", "://"+login+":"+password+"@", 1)
		if d == containerDSN {
			t.Fatalf("unexpected test DSN format: %q", containerDSN)
		}
		return d
	}
	p, err := Connect(ctx, ConnectConfig{
		ReadWriteDSN:  dsn(runtimeLogin),
		OwnerDSN:      dsn(ddlLogin),
		ReadWriteRole: runtimeRole,
		OwnerRole:     ddlRole,
		Schema:        schema,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(p.Close)

	olderCfg, err := pgx.ParseConfig(dsn(runtimeLogin))
	if err != nil {
		t.Fatal(err)
	}
	olderCfg.RuntimeParams["application_name"] = older
	olderConn, err := pgx.ConnectConfig(ctx, olderCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := olderConn.Exec(ctx, "SET ROLE "+id(runtimeRole)); err != nil {
		t.Fatal(err)
	}

	_, err = p.SweepActorCounts(ctx, 10)
	if !errors.Is(err, store.ErrActorCountSweepBlocked) || !strings.Contains(err.Error(), older) {
		t.Fatalf("SweepActorCounts with %q connected: got %v, want ErrActorCountSweepBlocked naming it", older, err)
	}
	if err := olderConn.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// The admin pool stays open and has no marker: sessions of other users,
	// such as an operator's, must not hold the count back.
	var sweep store.ActorCountSweep
	deadline := time.Now().Add(10 * time.Second)
	for {
		sweep, err = p.SweepActorCounts(ctx, 10)
		if err == nil || !errors.Is(err, store.ErrActorCountSweepBlocked) || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("SweepActorCounts after %q left: %v", older, err)
	}
	if !sweep.Done {
		t.Errorf("sweeping an empty store: got %+v, want done", sweep)
	}
}

// TestSweepActorCounts_DoesNotHoldWritersHostage checks that a writer stuck
// inside a transaction, such as a client that died mid-write, cannot make
// every other counted write wait behind a sweep queued for its lock.
// PostgreSQL queues a new shared lock behind a waiting exclusive one.
func TestSweepActorCounts_DoesNotHoldWritersHostage(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, countAtespace)

	stuck, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stuck.Rollback(ctx) //nolint:errcheck // test cleanup
	if _, err := stuck.Exec(ctx, actorCountSweepLockShared); err != nil {
		t.Fatal(err)
	}

	type result struct {
		err     error
		elapsed time.Duration
	}
	swept := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		start := time.Now()
		_, err := s.SweepActorCounts(ctx, 10)
		swept <- result{err, time.Since(start)}
	}()
	// Let the sweep queue for the lock before the write arrives.
	time.Sleep(100 * time.Millisecond)

	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err = s.CreateActor(writeCtx, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: countAtespace, Name: "behind-the-sweep"},
		ActorTemplate: countTemplates[0].ToObjectRef(),
	})
	if err != nil {
		t.Fatalf("CreateActor while a writer is stuck and the sweep waits: %v after %v", err, time.Since(start))
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("CreateActor waited %v behind the sweep", elapsed)
	}

	r := <-swept
	var pgErr *pgconn.PgError
	if !errors.As(r.err, &pgErr) || pgErr.Code != "55P03" {
		t.Errorf("SweepActorCounts with a stuck writer: got %v after %v, want a lock timeout", r.err, r.elapsed)
	}

	if err := stuck.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	finishSweep(t, s)
	if got, err := s.CountActors(ctx); err != nil || got.Counts[store.ActorCountKey{Template: countTemplates[0], State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}] != 1 {
		t.Errorf("CountActors after the sweep = %v, %v; want the one actor", got.Counts, err)
	}
}

// TestCountActors_ReportsEveryStateOfATemplate checks the counts of a small,
// known set of actors, zeros included, and that a template whose actors are
// all gone drops out.
func TestCountActors_ReportsEveryStateOfATemplate(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	h := newCountHarness(t, s, 3, 1, true)
	a := countTemplates[0]
	for _, ref := range h.refs {
		if err := h.apply(ctx, ref, opChangeTemplate); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.GetActor(ctx, ref); resources.ActorTemplateRefFromObjectRef(got.GetActorTemplate()) != a {
			if err := h.apply(ctx, ref, opChangeTemplate); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, op := range []countOp{opBind, opRun, opCrash} {
		if err := h.apply(ctx, h.refs[0], op); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
	}
	if err := h.apply(ctx, h.refs[1], opBind); err != nil {
		t.Fatal(err)
	}
	got, err := s.CountActors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[ateapi.ActorState]int64{
		ateapi.ActorState_ACTOR_STATE_RESUMING:   1,
		ateapi.ActorState_ACTOR_STATE_RUNNING:    0,
		ateapi.ActorState_ACTOR_STATE_SUSPENDING: 0,
		ateapi.ActorState_ACTOR_STATE_SUSPENDED:  1,
		ateapi.ActorState_ACTOR_STATE_CRASHED:    1,
		ateapi.ActorState_ACTOR_STATE_DELETING:   0,
		ateapi.ActorState_ACTOR_STATE_REVERTING:  0,
	}
	if len(got.Counts) != len(want) {
		t.Errorf("CountActors returned %d groups, want %d: %v", len(got.Counts), len(want), got.Counts)
	}
	for st, n := range want {
		if c, ok := got.Counts[store.ActorCountKey{Template: a, State: st}]; !ok || c != n {
			t.Errorf("%v %v = %d (present %v), want %d", a, st, c, ok, n)
		}
	}

	if err := h.apply(ctx, h.refs[1], opRelease); err != nil {
		t.Fatal(err)
	}
	for _, ref := range h.refs {
		for _, op := range []countOp{opMarkDeleting, opDelete} {
			if err := h.apply(ctx, ref, op); err != nil {
				t.Fatalf("%s on %s: %v", op, ref, err)
			}
		}
	}
	got, err = s.CountActors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Counts) != 0 {
		t.Errorf("CountActors after every actor is gone = %v, want nothing", got.Counts)
	}
}

// newCountHarness creates the actors, after finishing the first count sweep
// when sweepFirst is set, so their writes count from the start.
func newCountHarness(t *testing.T, s *Persistence, actors, workers int, sweepFirst bool) *countHarness {
	t.Helper()
	ctx := context.Background()
	if sweepFirst {
		finishSweep(t, s)
	}
	createTestAtespace(t, s, countAtespace)
	h := &countHarness{s: s, templates: countTemplates}
	for i := range workers {
		name := fmt.Sprintf("count-worker-%d", i)
		if _, err := s.CreateWorker(ctx, &ateapi.Worker{
			Metadata:        &ateapi.ResourceMetadata{Name: name},
			WorkerNamespace: "ns",
			WorkerPool:      "pool",
			WorkerPod:       name,
		}); err != nil {
			t.Fatalf("CreateWorker failed: %v", err)
		}
		h.workers = append(h.workers, name)
	}
	for i := range actors {
		ref := resources.ActorRef{Atespace: countAtespace, Name: fmt.Sprintf("count-actor-%d", i)}
		h.refs = append(h.refs, ref)
		if err := h.apply(ctx, ref, opCreate); err != nil {
			t.Fatalf("creating %s: %v", ref, err)
		}
	}
	return h
}

// step applies one transition the workflows could make from the actor's
// current state, picked at random.
func (h *countHarness) step(ctx context.Context, ref resources.ActorRef, r *rand.Rand) (countOp, error) {
	actor, err := h.s.GetActor(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		return opCreate, h.apply(ctx, ref, opCreate)
	}
	if err != nil {
		return opCreate, err
	}
	var choices []countOp
	switch actor.GetStatus().GetState() {
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
		choices = []countOp{opBind, opBind, opRevert, opMarkDeleting, opChangeTemplate}
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		choices = []countOp{opRun, opRun, opCrash, opMarkDeleting}
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		choices = []countOp{opMarkSuspending, opMarkSuspending, opCrash, opRevert, opMarkDeleting, opChangeTemplate}
	case ateapi.ActorState_ACTOR_STATE_SUSPENDING:
		choices = []countOp{opRelease, opRelease, opCrash}
	case ateapi.ActorState_ACTOR_STATE_CRASHED:
		choices = []countOp{opRevert, opMarkDeleting, opChangeTemplate}
	case ateapi.ActorState_ACTOR_STATE_REVERTING:
		choices = []countOp{opRelease, opCrash, opMarkDeleting}
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		choices = []countOp{opDelete}
	default:
		return opCreate, fmt.Errorf("unexpected state %v", actor.GetStatus().GetState())
	}
	op := choices[r.IntN(len(choices))]
	return op, h.applyTo(ctx, actor, op, h.workers[r.IntN(len(h.workers))])
}

// apply reads the actor and applies op to it, binding to the first worker.
// An actor is created in a template picked by its name.
func (h *countHarness) apply(ctx context.Context, ref resources.ActorRef, op countOp) error {
	if op == opCreate {
		_, err := h.s.CreateActor(ctx, &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
			ActorTemplate: h.templates[int(actorCountShard(ref.Name))%len(h.templates)].ToObjectRef(),
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		})
		return err
	}
	actor, err := h.s.GetActor(ctx, ref)
	if err != nil {
		return err
	}
	return h.applyTo(ctx, actor, op, h.workers[0])
}

// applyTo makes the store call the workflow makes for op. Releases go
// through UpdateActorAndRelease, which is a no-op on the assignment when the
// actor holds none, as for a CRASHED actor being reverted.
func (h *countHarness) applyTo(ctx context.Context, actor *ateapi.Actor, op countOp, worker string) error {
	ref := resources.ActorRefFromActor(actor)
	pre := store.PreconditionFrom(actor)
	setState := func(st ateapi.ActorState) func(*ateapi.Actor) error {
		return func(a *ateapi.Actor) error { a.Status.State = st; return nil }
	}
	release := func(st ateapi.ActorState) func(*ateapi.Actor) error {
		return func(a *ateapi.Actor) error { a.Status.State = st; a.Status.WorkerAssignment = nil; return nil }
	}
	var err error
	switch op {
	case opBind:
		assignment := &ateapi.ActorAssignment{
			Actor:     &ateapi.ObjectRef{Atespace: ref.Atespace, Name: ref.Name},
			ActorUid:  actor.GetMetadata().GetUid(),
			Resources: resources.CPUMemory(100, 1<<20),
		}
		_, err = h.s.BindActorToWorker(ctx, worker, assignment, nil, ref, pre, func(a *ateapi.Actor) error {
			a.Status.State = ateapi.ActorState_ACTOR_STATE_RESUMING
			a.Status.WorkerAssignment = &ateapi.WorkerAssignment{Worker: &ateapi.ObjectRef{Name: worker}}
			return nil
		})
	case opRun:
		_, err = h.s.UpdateActor(ctx, ref, pre, setState(ateapi.ActorState_ACTOR_STATE_RUNNING))
	case opMarkSuspending:
		_, err = h.s.UpdateActor(ctx, ref, pre, setState(ateapi.ActorState_ACTOR_STATE_SUSPENDING))
	case opRelease:
		// SUSPENDING and REVERTING both finish in SUSPENDED.
		_, err = h.s.UpdateActorAndRelease(ctx, ref, pre, release(ateapi.ActorState_ACTOR_STATE_SUSPENDED))
	case opCrash:
		_, err = h.s.UpdateActorAndRelease(ctx, ref, pre, release(ateapi.ActorState_ACTOR_STATE_CRASHED))
	case opRevert:
		// A revert keeps the worker of a RUNNING actor until it finishes.
		_, err = h.s.UpdateActor(ctx, ref, pre, setState(ateapi.ActorState_ACTOR_STATE_REVERTING))
	case opChangeTemplate:
		_, err = h.s.UpdateActor(ctx, ref, pre, func(a *ateapi.Actor) error {
			for _, t := range h.templates {
				if t != resources.ActorTemplateRefFromObjectRef(a.GetActorTemplate()) {
					a.ActorTemplate = t.ToObjectRef()
					return nil
				}
			}
			return nil
		})
	case opMarkDeleting:
		_, err = h.s.MarkActorForDeletion(ctx, ref, pre, setState(ateapi.ActorState_ACTOR_STATE_DELETING))
	case opDelete:
		if actor.GetStatus().GetWorkerAssignment() != nil {
			// The delete workflow releases the worker first, keeping DELETING.
			_, err = h.s.UpdateActorAndRelease(ctx, ref, pre, release(ateapi.ActorState_ACTOR_STATE_DELETING))
			return err
		}
		_, err = h.s.DeleteActor(ctx, ref, pre)
	default:
		err = fmt.Errorf("unknown op %d", op)
	}
	return err
}

// expectedCountRace reports the errors two writers racing on one actor get.
func expectedCountRace(err error) bool {
	return errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrNotFound) ||
		errors.Is(err, store.ErrAlreadyExists) || errors.Is(err, store.ErrUIDConflict)
}

func (h *countHarness) compare(ctx context.Context) error {
	return compareActorCounts(ctx, h.s.pool)
}

// compareActorCounts checks CountActors against a full count of the actors
// table, both read in one REPEATABLE READ snapshot. It also checks that
// every template with an actor reports every state.
func compareActorCounts(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // read only
	got, err := countActors(ctx, tx)
	if err != nil {
		return fmt.Errorf("countActors: %w", err)
	}
	want := map[store.ActorCountKey]int64{}
	templates := map[resources.ActorTemplateRef]bool{}
	rows, err := tx.Query(ctx, `SELECT proto FROM actors`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return err
		}
		a := &ateapi.Actor{}
		if err := unmarshalStored(b, a); err != nil {
			return err
		}
		t := resources.ActorTemplateRefFromObjectRef(a.GetActorTemplate())
		want[store.ActorCountKey{Template: t, State: a.GetStatus().GetState()}]++
		templates[t] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for k, n := range got.Counts {
		if want[k] != n {
			return fmt.Errorf("%v %v: CountActors says %d, the table has %d", k.Template, k.State, n, want[k])
		}
	}
	for k, n := range want {
		if got.Counts[k] != n {
			return fmt.Errorf("%v %v: CountActors says %d, the table has %d", k.Template, k.State, got.Counts[k], n)
		}
	}
	for t := range templates {
		for _, st := range actorStates {
			if _, ok := got.Counts[store.ActorCountKey{Template: t, State: st}]; !ok {
				return fmt.Errorf("%v has actors but CountActors reports nothing for %v", t, st)
			}
		}
	}
	return nil
}

func (h *countHarness) assertExact(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := h.compare(ctx); err != nil {
		t.Error(err)
	}
}
