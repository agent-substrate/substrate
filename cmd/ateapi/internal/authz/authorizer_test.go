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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/language/pkg/go/transformer"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/storage/storagewrappers"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestContextualTuples(t *testing.T) {
	parentGlobal := func(atespace string) *openfgav1.TupleKey {
		return &openfgav1.TupleKey{User: GlobalRootObject, Relation: "parent_global", Object: atespace}
	}
	parentAtespace := func(atespace, object string) *openfgav1.TupleKey {
		return &openfgav1.TupleKey{User: atespace, Relation: "parent_atespace", Object: object}
	}

	tests := []struct {
		name   string
		object string
		want   []*openfgav1.TupleKey
	}{
		{
			name:   "global has no parent",
			object: GlobalRootObject,
			want:   nil,
		},
		{
			name:   "atespace",
			object: AtespaceObject("team-a"),
			want:   []*openfgav1.TupleKey{parentGlobal("atespace:team-a")},
		},
		{
			name:   "worker",
			object: WorkerObject("w-1"),
			want:   []*openfgav1.TupleKey{parentGlobal("worker:w-1")},
		},
		{
			name:   "csi driver",
			object: CSIDriverObject("csi-nfs"),
			want:   []*openfgav1.TupleKey{parentGlobal("csi_driver:csi-nfs")},
		},
		{
			name:   "external volume class",
			object: ExternalVolumeClassObject("nfs-gold"),
			want:   []*openfgav1.TupleKey{parentGlobal("external_volume_class:nfs-gold")},
		},
		{
			name:   "actor",
			object: ActorObject("team-a", "runner"),
			want: []*openfgav1.TupleKey{
				parentAtespace("atespace:team-a", "actor:team-a/runner"),
				parentGlobal("atespace:team-a"),
			},
		},
		{
			name:   "actor template",
			object: ActorTemplateObject("shared", "tmpl"),
			want: []*openfgav1.TupleKey{
				parentAtespace("atespace:shared", "actor_template:shared/tmpl"),
				parentGlobal("atespace:shared"),
			},
		},
		{
			name:   "external volume",
			object: ExternalVolumeObject("team-a", "ctx"),
			want: []*openfgav1.TupleKey{
				parentAtespace("atespace:team-a", "external_volume:team-a/ctx"),
				parentGlobal("atespace:team-a"),
			},
		},
		{
			name:   "parent of an escaped actor is the atespace's own object",
			object: ActorObject("a/b", "c"),
			want: []*openfgav1.TupleKey{
				parentAtespace(AtespaceObject("a/b"), ActorObject("a/b", "c")),
				parentGlobal(AtespaceObject("a/b")),
			},
		},
		{
			name:   "actor without an atespace separator has no parent",
			object: "actor:runner",
			want:   nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := contextualTuples(tc.object)
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("contextualTuples(%q) mismatch (-want +got):\n%s", tc.object, diff)
			}
		})
	}
}

func TestScopeCanonicalObject(t *testing.T) {
	tests := []struct {
		name      string
		relation  string
		object    string
		wantScope string
		wantExact bool
	}{
		{
			name:      "global root is exact",
			relation:  RelationCanCreateAtespace,
			object:    GlobalRootObject,
			wantScope: GlobalRootObject,
			wantExact: true,
		},
		{
			name:      "non-root global rejected",
			relation:  RelationCanCreateAtespace,
			object:    "global:other",
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "atespace is exact",
			relation:  RelationCanGet,
			object:    AtespaceObject("team-a"),
			wantScope: "atespace:team-a",
			wantExact: true,
		},
		{
			name:      "escaped slash in atespace stays valid",
			relation:  RelationCanGet,
			object:    AtespaceObject("team/a"),
			wantScope: AtespaceObject("team/a"),
			wantExact: true,
		},
		{
			name:      "unescaped slash in atespace rejected",
			relation:  RelationCanGet,
			object:    "atespace:team/a",
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "worker maps to probe",
			relation:  RelationCanGet,
			object:    WorkerObject("w-1"),
			wantScope: "worker:" + scopeProbeSuffix,
			wantExact: false,
		},
		{
			name:      "worker probe sentinel rejected",
			relation:  RelationCanGet,
			object:    "worker:" + scopeProbeSuffix,
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "actor maps to atespace probe",
			relation:  RelationCanUpdate,
			object:    ActorObject("team-a", "sandbox-1"),
			wantScope: "actor:team-a/" + scopeProbeSuffix,
			wantExact: false,
		},
		{
			name:      "actor probe sentinel rejected",
			relation:  RelationCanUpdate,
			object:    "actor:team-a/" + scopeProbeSuffix,
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "actor extra slash rejected",
			relation:  RelationCanUpdate,
			object:    "actor:team-a/sub/name",
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "worker credential mint relation bypassed",
			relation:  "can_mint_worker_actor_credential",
			object:    ActorObject("team-a", "sandbox-1"),
			wantScope: "",
			wantExact: false,
		},
		{
			name:      "actor host_node relation bypassed",
			relation:  "host_node",
			object:    ActorObject("team-a", "sandbox-1"),
			wantScope: "",
			wantExact: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotScope, gotExact := scopeCanonicalObject(tc.relation, tc.object)
			if gotScope != tc.wantScope || gotExact != tc.wantExact {
				t.Errorf("scopeCanonicalObject(%q, %q) = (%q, %v), want (%q, %v)",
					tc.relation, tc.object, gotScope, gotExact, tc.wantScope, tc.wantExact)
			}
		})
	}
}

// TestModelHasNoNonMonotonicRewrites guards scopeCanonicalObject's soundness:
//  1. Probing <type>:<atespace>/__ate_scope_probe__ implies permission on every
//     sibling resource in <atespace> only while model.fga contains no
//     Difference ("but not"), Intersection ("and"), or conditional tuple rules.
//  2. Every TupleToUserset (directly or transitively via ComputedUserset) must
//     traverse only structural scope parents (parent_atespace or parent_global)
//     unless its (type, relation) is explicitly exempted in
//     nonScopeCacheableRelations.
func TestModelHasNoNonMonotonicRewrites(t *testing.T) {
	model, err := transformer.TransformDSLToProto(modelDSL)
	if err != nil {
		t.Fatalf("TransformDSLToProto failed: %v", err)
	}
	if len(model.GetConditions()) > 0 {
		t.Fatalf("model.fga defines conditions %v; audit scopeCanonicalObject before allowing conditions", model.GetConditions())
	}

	relsByType := make(map[string]map[string]*openfgav1.Userset, len(model.GetTypeDefinitions()))
	for _, td := range model.GetTypeDefinitions() {
		relsByType[td.GetType()] = td.GetRelations()
	}

	for tr := range nonScopeCacheableRelations {
		if _, ok := relsByType[tr.objectType][tr.relation]; !ok {
			t.Errorf("nonScopeCacheableRelations contains stale entry %s#%s not present in model.fga", tr.objectType, tr.relation)
		}
	}

	var checkMonotonic func(typeName, relName string, u *openfgav1.Userset)
	checkMonotonic = func(typeName, relName string, u *openfgav1.Userset) {
		if u == nil {
			return
		}
		switch v := u.Userset.(type) {
		case *openfgav1.Userset_Difference:
			t.Errorf("%s#%s uses 'but not' (Difference); exempt it from scopeCanonicalObject", typeName, relName)
		case *openfgav1.Userset_Intersection:
			t.Errorf("%s#%s uses 'and' (Intersection); audit scopeCanonicalObject", typeName, relName)
		case *openfgav1.Userset_Union:
			for _, child := range v.Union.GetChild() {
				checkMonotonic(typeName, relName, child)
			}
		}
	}

	var findNonScopeTupleset func(typeName, relName string, u *openfgav1.Userset, seen map[string]bool) string
	findNonScopeTupleset = func(typeName, relName string, u *openfgav1.Userset, seen map[string]bool) string {
		if u == nil {
			return ""
		}
		switch v := u.Userset.(type) {
		case *openfgav1.Userset_TupleToUserset:
			ts := v.TupleToUserset.GetTupleset().GetRelation()
			if ts != "parent_atespace" && ts != "parent_global" {
				return ts
			}
		case *openfgav1.Userset_ComputedUserset:
			target := v.ComputedUserset.GetRelation()
			if !seen[target] {
				seen[target] = true
				if ts := findNonScopeTupleset(typeName, target, relsByType[typeName][target], seen); ts != "" {
					return ts
				}
			}
		case *openfgav1.Userset_Union:
			for _, child := range v.Union.GetChild() {
				if ts := findNonScopeTupleset(typeName, relName, child, seen); ts != "" {
					return ts
				}
			}
		case *openfgav1.Userset_Intersection:
			for _, child := range v.Intersection.GetChild() {
				if ts := findNonScopeTupleset(typeName, relName, child, seen); ts != "" {
					return ts
				}
			}
		case *openfgav1.Userset_Difference:
			if ts := findNonScopeTupleset(typeName, relName, v.Difference.GetBase(), seen); ts != "" {
				return ts
			}
			if ts := findNonScopeTupleset(typeName, relName, v.Difference.GetSubtract(), seen); ts != "" {
				return ts
			}
		}
		return ""
	}

	for _, td := range model.GetTypeDefinitions() {
		typeName := td.GetType()
		for relName, userset := range td.GetRelations() {
			checkMonotonic(typeName, relName, userset)
			if ts := findNonScopeTupleset(typeName, relName, userset, map[string]bool{relName: true}); ts != "" {
				if _, exempted := nonScopeCacheableRelations[typeRelation{objectType: typeName, relation: relName}]; !exempted {
					t.Errorf("%s#%s resolves through non-scope tupleset %q; add it to nonScopeCacheableRelations", typeName, relName, ts)
				}
			}
		}
	}
}

func TestSplitCacheTTL(t *testing.T) {
	tests := []struct {
		total        time.Duration
		wantScope    time.Duration
		wantIterator time.Duration
	}{
		{total: 0, wantScope: 0, wantIterator: 0},
		{total: -time.Second, wantScope: 0, wantIterator: 0},
		{total: 10 * time.Second, wantScope: 5 * time.Second, wantIterator: 5 * time.Second},
		{total: 61 * time.Millisecond, wantScope: 30500 * time.Microsecond, wantIterator: 30500 * time.Microsecond},
		{total: 3 * time.Nanosecond, wantScope: 2 * time.Nanosecond, wantIterator: time.Nanosecond},
		{total: time.Nanosecond, wantScope: time.Nanosecond, wantIterator: 0},
	}
	for _, tc := range tests {
		gotScope, gotIter := splitCacheTTL(tc.total)
		if gotScope != tc.wantScope || gotIter != tc.wantIterator {
			t.Errorf("splitCacheTTL(%v) = (%v, %v), want (%v, %v)", tc.total, gotScope, gotIter, tc.wantScope, tc.wantIterator)
		}
		if tc.total > 0 && gotScope+gotIter != tc.total {
			t.Errorf("splitCacheTTL(%v) sum = %v, want %v", tc.total, gotScope+gotIter, tc.total)
		}
	}
}

func TestCheckCache_StaleIteratorFlushAfterInvalidate(t *testing.T) {
	cache, err := newCheckCache(128, time.Minute)
	if err != nil {
		t.Fatalf("newCheckCache failed: %v", err)
	}
	t.Cleanup(cache.Stop)

	makeKey := func(name string) keys.Key {
		b := keys.GetBuilder()
		defer b.Close()
		b.EncodeString(name)
		return b.Key()
	}

	// Simulate an OpenFGA cachedIterator that started reading before a commit.
	preCommitTime := time.Now()
	time.Sleep(2 * time.Millisecond)

	// Commit finishes and invalidates the cache.
	cache.Invalidate()

	// Case 1: Pre-commit iterator flushes asynchronously after Invalidate().
	// Set must drop it and Get must return nil.
	k1 := makeKey("pre-commit-flush")
	staleEntry := &storage.TupleIteratorCacheEntry{
		Tuples:       []*storage.TupleRecord{{ObjectType: "atespace", ObjectID: "ns", Relation: "editor", UserObjectType: "user", UserObjectID: "alice"}},
		LastModified: preCommitTime,
	}
	cache.Set(k1, staleEntry, time.Minute)
	if got := cache.Get(k1); got != nil {
		t.Fatalf("expected nil for pre-invalidation TupleIteratorCacheEntry flushed after Invalidate, got %#v", got)
	}

	// Case 2: Even if a stale entry lands in the underlying LRU under the
	// current generation, Get must treat it as a miss and evict it.
	k2 := makeKey("pre-commit-in-lru")
	cache.lru.Set(k2, cachedEntry{generation: cache.generation.Load(), value: staleEntry}, time.Minute)
	if got := cache.Get(k2); got != nil {
		t.Fatalf("expected Get to reject pre-invalidation entry in LRU, got %#v", got)
	}
	if raw := cache.lru.Get(k2); raw != nil {
		t.Fatalf("expected Get to delete rejected stale entry from LRU, got %#v", raw)
	}

	// Case 3: V2IteratorCacheEntry with pre-invalidation LastModified is also rejected.
	k3 := makeKey("pre-commit-v2")
	staleV2 := &storagewrappers.V2IteratorCacheEntry{LastModified: preCommitTime}
	cache.Set(k3, staleV2, time.Minute)
	if got := cache.Get(k3); got != nil {
		t.Fatalf("expected nil for pre-invalidation V2IteratorCacheEntry, got %#v", got)
	}

	// Case 4: A post-invalidation read must be cached and returned normally.
	time.Sleep(2 * time.Millisecond)
	k4 := makeKey("post-commit-read")
	freshEntry := &storage.TupleIteratorCacheEntry{LastModified: time.Now()}
	cache.Set(k4, freshEntry, time.Minute)
	if got := cache.Get(k4); got != freshEntry {
		t.Fatalf("expected fresh post-invalidation entry to hit, got %#v", got)
	}
}

func TestCheckScopeSingleflightCoalescesConcurrentProbes(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	a := &Authorizer{
		cache: &checkCache{scopeTTL: 10 * time.Second},
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-release
			return true, nil
		},
	}
	sKey := scopeCheckKey{kind: "jwt", user: "user:alice", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
	gen := a.cache.generation.Load()

	const callers = 32
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
			if err != nil || !ok {
				errs <- err
			}
		}()
	}
	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected probe failure: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced OpenFGA Check call, got %d", got)
	}
	if allowed, hit := a.getScopeDecision(sKey, gen, time.Now()); !hit || !allowed {
		t.Fatalf("expected scopeCache positive entry to be populated, got (allowed=%v, hit=%v)", allowed, hit)
	}
}

func TestCheckScopeSingleflightLeaderCancelDoesNotAbortWaiters(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	a := &Authorizer{
		cache: &checkCache{scopeTTL: 10 * time.Second},
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			close(started)
			<-release
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return true, nil
		},
	}
	sKey := scopeCheckKey{kind: "jwt", user: "user:bob", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
	gen := a.cache.generation.Load()

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	leaderErr := make(chan error, 1)
	waiterRes := make(chan bool, 1)
	go func() {
		defer wg.Done()
		_, err := a.checkScopeSingleflight(leaderCtx, sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		leaderErr <- err
	}()
	<-started
	go func() {
		defer wg.Done()
		ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		waiterRes <- (err == nil && ok)
	}()
	// Wait until the follower has registered on the flight before canceling the leader.
	deadline := time.Now().Add(time.Second)
	for {
		a.flightMu.Lock()
		fl := a.flights[scopeFlightKey{key: sKey, generation: gen}]
		waiters := 0
		if fl != nil {
			waiters = fl.waiters
		}
		a.flightMu.Unlock()
		if waiters == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for follower to join flight (waiters=%d)", waiters)
		}
		time.Sleep(time.Millisecond)
	}

	cancelLeader()
	// Leader must unblock promptly while the probe is still stalled on release.
	select {
	case err := <-leaderErr:
		if apierror.Code(err) != codes.Canceled || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Canceled for canceled leader, got %v (%v)", apierror.Code(err), err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled leader blocked waiting on stalled probe")
	}

	close(release)
	wg.Wait()
	if !<-waiterRes {
		t.Fatal("waiter failed after leader context canceled")
	}
}

func TestCheckScopeSingleflightLastWaiterCancelsProbe(t *testing.T) {
	t.Run("solo_leader_short_deadline", func(t *testing.T) {
		probeCtxCanceled := make(chan struct{})
		a := &Authorizer{
			cache:             &checkCache{scopeTTL: 10 * time.Second},
			scopeProbeTimeout: 10 * time.Second,
			checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
				<-ctx.Done()
				close(probeCtxCanceled)
				return false, ctx.Err()
			},
		}
		sKey := scopeCheckKey{kind: "jwt", user: "user:solo", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
		gen := a.cache.generation.Load()

		leaderCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := a.checkScopeSingleflight(leaderCtx, sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		elapsed := time.Since(start)
		if apierror.Code(err) != codes.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded for short-deadline leader, got %v (%v)", apierror.Code(err), err)
		}
		if elapsed > time.Second {
			t.Fatalf("short-deadline leader blocked for %v instead of honoring its deadline", elapsed)
		}
		select {
		case <-probeCtxCanceled:
		case <-time.After(time.Second):
			t.Fatal("bgCtx was not canceled when solo leader left")
		}
	})

	t.Run("leader_then_follower_cancel_cancels_probe_and_allows_fresh_retry", func(t *testing.T) {
		var calls atomic.Int32
		firstStarted := make(chan struct{})
		firstProbeCanceled := make(chan struct{})
		a := &Authorizer{
			cache:             &checkCache{scopeTTL: 10 * time.Second},
			scopeProbeTimeout: 10 * time.Second,
			checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
				if calls.Add(1) == 1 {
					close(firstStarted)
					<-ctx.Done()
					close(firstProbeCanceled)
					return false, ctx.Err()
				}
				return true, nil
			},
		}
		sKey := scopeCheckKey{kind: "jwt", user: "user:pair", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
		gen := a.cache.generation.Load()

		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		followerCtx, cancelFollower := context.WithCancel(context.Background())
		leaderErr := make(chan error, 1)
		followerErr := make(chan error, 1)

		go func() {
			_, err := a.checkScopeSingleflight(leaderCtx, sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
			leaderErr <- err
		}()
		<-firstStarted
		go func() {
			_, err := a.checkScopeSingleflight(followerCtx, sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
			followerErr <- err
		}()

		deadline := time.Now().Add(time.Second)
		for {
			a.flightMu.Lock()
			fl := a.flights[scopeFlightKey{key: sKey, generation: gen}]
			waiters := 0
			if fl != nil {
				waiters = fl.waiters
			}
			a.flightMu.Unlock()
			if waiters == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for follower (waiters=%d)", waiters)
			}
			time.Sleep(time.Millisecond)
		}

		// Canceling only the leader must NOT cancel bgCtx while follower is still waiting.
		cancelLeader()
		if err := <-leaderErr; apierror.Code(err) != codes.Canceled {
			t.Fatalf("leader err = %v, want Canceled", err)
		}
		select {
		case <-firstProbeCanceled:
			t.Fatal("bgCtx canceled prematurely while follower was still waiting")
		case <-time.After(20 * time.Millisecond):
		}

		// Canceling the last waiter must cancel bgCtx immediately and detach the flight.
		cancelFollower()
		if err := <-followerErr; apierror.Code(err) != codes.Canceled {
			t.Fatalf("follower err = %v, want Canceled", err)
		}
		select {
		case <-firstProbeCanceled:
		case <-time.After(time.Second):
			t.Fatal("bgCtx was not canceled after last waiter left")
		}

		// A fresh caller must immediately start a new flight and succeed.
		ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		if err != nil || !ok {
			t.Fatalf("fresh retry after canceled flight = (%v, %v), want (true, nil)", ok, err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("checkRaw calls = %d, want 2", got)
		}
	})
}

func TestCheckScopeSingleflightPanicDoesNotWedgeKey(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	releasePanic := make(chan struct{})

	a := &Authorizer{
		cache: &checkCache{scopeTTL: 10 * time.Second},
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-releasePanic
				panic("simulated checkRaw crash")
			}
			return true, nil
		},
	}
	sKey := scopeCheckKey{kind: "jwt", user: "user:panic", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
	gen := a.cache.generation.Load()

	leaderErr := make(chan error, 1)
	followerErr := make(chan error, 1)
	go func() {
		_, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		leaderErr <- err
	}()
	<-started
	go func() {
		_, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		followerErr <- err
	}()

	deadline := time.Now().Add(time.Second)
	for {
		a.flightMu.Lock()
		fl := a.flights[scopeFlightKey{key: sKey, generation: gen}]
		waiters := 0
		if fl != nil {
			waiters = fl.waiters
		}
		a.flightMu.Unlock()
		if waiters == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for follower (waiters=%d)", waiters)
		}
		time.Sleep(time.Millisecond)
	}

	close(releasePanic)
	for name, ch := range map[string]chan error{"leader": leaderErr, "follower": followerErr} {
		select {
		case err := <-ch:
			if apierror.Code(err) != codes.Internal {
				t.Fatalf("%s err = %v (code %v), want Internal", name, err, apierror.Code(err))
			}
		case <-time.After(time.Second):
			t.Fatalf("%s wedged after checkRaw panic", name)
		}
	}

	// Subsequent call for the same key must not be wedged or cached as denied.
	ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
	if err != nil || !ok {
		t.Fatalf("retry after panic = (%v, %v), want (true, nil)", ok, err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("checkRaw calls = %d, want 2", got)
	}
}

func TestCheckScopeSingleflightProbeTimeoutMapsToUnavailable(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})

	a := &Authorizer{
		cache:             &checkCache{scopeTTL: 10 * time.Second},
		scopeProbeTimeout: 40 * time.Millisecond,
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-ctx.Done()
				return false, fmt.Errorf("authz: %w", ctx.Err())
			}
			return true, nil
		},
	}
	sKey := scopeCheckKey{kind: "jwt", user: "user:slow", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
	gen := a.cache.generation.Load()

	leaderErr := make(chan error, 1)
	followerErr := make(chan error, 1)
	go func() {
		_, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		leaderErr <- err
	}()
	<-started
	// Fresh waiter joins mid-flight with its own uncanceled context.
	go func() {
		_, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		followerErr <- err
	}()

	for name, ch := range map[string]chan error{"leader": leaderErr, "follower": followerErr} {
		select {
		case err := <-ch:
			if apierror.Code(err) != codes.Unavailable {
				t.Fatalf("%s err = %v (code %v), want Unavailable", name, err, apierror.Code(err))
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s err leaked context.DeadlineExceeded: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s did not return after probe timeout", name)
		}
	}

	// Timeout error must not be cached; next caller succeeds.
	ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
	if err != nil || !ok {
		t.Fatalf("retry after probe timeout = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestCheckScopeSingleflightProbeStartAndCancelRace(t *testing.T) {
	t.Run("ttl_anchored_to_probe_start", func(t *testing.T) {
		const ttl = time.Minute
		var returnTime time.Time
		a := &Authorizer{
			cache: &checkCache{scopeTTL: ttl},
			checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
				entered := time.Now()
				for !time.Now().After(entered) {
					runtime.Gosched()
				}
				returnTime = time.Now()
				return true, nil
			},
		}
		sKey := scopeCheckKey{kind: "jwt", user: "user:ttl", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
		gen := a.cache.generation.Load()

		beforeCall := time.Now()
		ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		if err != nil || !ok {
			t.Fatalf("checkScopeSingleflight = (%v, %v), want (true, nil)", ok, err)
		}

		a.scopeMu.Lock()
		elem, found := a.posScopeCache.entries[sKey]
		var expiresAt time.Time
		if found {
			expiresAt = elem.Value.(*scopeLRUEntry).expiresAt
		}
		a.scopeMu.Unlock()
		if !found {
			t.Fatal("expected positive scope cache entry")
		}
		if expiresAt.Before(beforeCall.Add(ttl)) {
			t.Fatalf("expiresAt %v is earlier than beforeCall+ttl %v", expiresAt, beforeCall.Add(ttl))
		}
		if !expiresAt.Before(returnTime.Add(ttl)) {
			t.Fatalf("expiresAt %v is not anchored before checkRaw return %v (want < %v)", expiresAt, returnTime, returnTime.Add(ttl))
		}
	})

	t.Run("detached_flight_does_not_overwrite_newer_flight", func(t *testing.T) {
		var calls atomic.Int32
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})

		a := &Authorizer{
			cache:             &checkCache{scopeTTL: time.Minute},
			scopeProbeTimeout: 10 * time.Second,
			checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
				if calls.Add(1) == 1 {
					close(firstStarted)
					<-ctx.Done()
					<-releaseFirst
					// Simulate checkRaw returning a stale result after bgCtx was canceled.
					return false, nil
				}
				return true, nil
			},
		}
		sKey := scopeCheckKey{kind: "jwt", user: "user:race", relation: RelationCanUpdate, scopeObj: "actor:ns/" + scopeProbeSuffix}
		gen := a.cache.generation.Load()
		fKey := scopeFlightKey{key: sKey, generation: gen}

		firstCtx, cancelFirst := context.WithCancel(context.Background())
		firstErr := make(chan error, 1)
		go func() {
			_, err := a.checkScopeSingleflight(firstCtx, sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
			firstErr <- err
		}()
		<-firstStarted

		a.flightMu.Lock()
		firstFlight := a.flights[fKey]
		a.flightMu.Unlock()
		if firstFlight == nil {
			t.Fatal("expected first flight to be registered")
		}

		// Cancel the sole waiter so the first flight detaches and cancels bgCtx.
		cancelFirst()
		if err := <-firstErr; apierror.Code(err) != codes.Canceled {
			t.Fatalf("first caller err = %v, want Canceled", err)
		}

		// Start and complete a newer flight that caches allow=true.
		ok, err := a.checkScopeSingleflight(context.Background(), sKey, gen, sKey.user, sKey.relation, sKey.scopeObj)
		if err != nil || !ok {
			t.Fatalf("second flight = (%v, %v), want (true, nil)", ok, err)
		}

		// Let the detached first flight finish with (false, nil).
		close(releaseFirst)
		select {
		case <-firstFlight.done:
		case <-time.After(time.Second):
			t.Fatal("detached first flight did not finish")
		}

		// The newer flight's allow=true entry must remain intact.
		if allowed, hit := a.getScopeDecision(sKey, gen, time.Now()); !hit || !allowed {
			t.Fatalf("getScopeDecision = (allowed=%v, hit=%v), want (true, true)", allowed, hit)
		}
	})
}

func TestAuthorizer_NegativeScopeCacheSkipsProbe(t *testing.T) {
	var (
		mu             sync.Mutex
		scopeAllow     bool
		directAllowed  = map[string]bool{ActorObject("ns", "only-bob"): true}
		checkedObjects []string
	)

	cache := &checkCache{scopeTTL: 40 * time.Millisecond}
	a := &Authorizer{
		cache: cache,
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			checkedObjects = append(checkedObjects, object)
			if strings.HasSuffix(object, scopeProbeSuffix) || object == AtespaceObject("ns") {
				return scopeAllow, nil
			}
			return scopeAllow || directAllowed[object], nil
		},
	}
	takeCalls := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := append([]string(nil), checkedObjects...)
		checkedObjects = nil
		return out
	}

	bobCtx := principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "bob", Kind: principal.KindJWT})

	// 1. Cold miss for per-actor-only caller: probe (false, cached) + direct object (true).
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "only-bob")); err != nil {
		t.Fatalf("expected bob allowed on direct actor, got %v", err)
	}
	if got := takeCalls(); len(got) != 2 || !strings.HasSuffix(got[0], scopeProbeSuffix) || got[1] != ActorObject("ns", "only-bob") {
		t.Fatalf("cold miss calls = %v, want [probe, only-bob]", got)
	}

	// 2. Subsequent check on direct actor skips the probe (1 check instead of 2).
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "only-bob")); err != nil {
		t.Fatalf("expected bob allowed on direct actor (cached negative probe), got %v", err)
	}
	if got := takeCalls(); len(got) != 1 || got[0] != ActorObject("ns", "only-bob") {
		t.Fatalf("warm negative probe direct-actor calls = %v, want [only-bob]", got)
	}

	// 3. Denied sibling actor also skips the probe (1 check instead of 2).
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "other-actor")); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on sibling actor, got %v", err)
	}
	if got := takeCalls(); len(got) != 1 || got[0] != ActorObject("ns", "other-actor") {
		t.Fatalf("warm negative probe denied-sibling calls = %v, want [other-actor]", got)
	}

	// 4. Exact-scope object (atespace) negative hit serves PermissionDenied with 0 checks.
	if err := a.Check(bobCtx, RelationCanGet, AtespaceObject("ns")); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on atespace cold miss, got %v", err)
	}
	if got := takeCalls(); len(got) != 1 || got[0] != AtespaceObject("ns") {
		t.Fatalf("cold atespace calls = %v, want [atespace:ns]", got)
	}
	if err := a.Check(bobCtx, RelationCanGet, AtespaceObject("ns")); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on atespace warm negative hit, got %v", err)
	}
	if got := takeCalls(); len(got) != 0 {
		t.Fatalf("warm exact negative hit made %d checks (%v), want 0", len(got), got)
	}

	// 5. Invalidate() clears the negative cache so a newly granted scope role takes effect immediately.
	mu.Lock()
	scopeAllow = true
	mu.Unlock()
	cache.Invalidate()
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "other-actor")); err != nil {
		t.Fatalf("expected allow after Invalidate(), got %v", err)
	}
	if got := takeCalls(); len(got) != 1 || !strings.HasSuffix(got[0], scopeProbeSuffix) {
		t.Fatalf("post-invalidate calls = %v, want [probe]", got)
	}

	// 6. TTL expiry also clears a negative cache entry without explicit Invalidate().
	mu.Lock()
	scopeAllow = false
	mu.Unlock()
	cache.Invalidate()
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "other-actor")); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied after revoke, got %v", err)
	}
	_ = takeCalls()

	mu.Lock()
	scopeAllow = true
	mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	if err := a.Check(bobCtx, RelationCanResume, ActorObject("ns", "other-actor")); err != nil {
		t.Fatalf("expected allow after negative scope cache TTL expiry, got %v", err)
	}
}

func TestAuthorizer_ScopeCacheLRUBoundedAndNegativeFloodIsolated(t *testing.T) {
	cache := &checkCache{scopeTTL: time.Minute}
	const currentGen = uint64(2)
	cache.generation.Store(currentGen)
	a := &Authorizer{cache: cache}
	base := time.Now()

	// Fill positive cache to capacity: entry 0 is inserted first, then touched so
	// entry 1 becomes the least-recently-used key.
	hotKey := scopeCheckKey{kind: "jwt", user: "user:pos-0", relation: RelationCanGet, scopeObj: "atespace:ns-0"}
	coldKey := scopeCheckKey{kind: "jwt", user: "user:pos-1", relation: RelationCanGet, scopeObj: "atespace:ns-1"}
	for i := range maxPositiveScopeCacheEntries {
		k := scopeCheckKey{kind: "jwt", user: fmt.Sprintf("user:pos-%d", i), relation: RelationCanGet, scopeObj: fmt.Sprintf("atespace:ns-%d", i)}
		a.putScopeDecision(k, currentGen, true, base)
	}
	if allowed, hit := a.getScopeDecision(hotKey, currentGen, base); !hit || !allowed {
		t.Fatalf("expected hot positive key to hit before overflow, got (allowed=%v, hit=%v)", allowed, hit)
	}

	overflowPos := scopeCheckKey{kind: "jwt", user: "user:pos-overflow", relation: RelationCanGet, scopeObj: "atespace:ns-overflow"}
	a.putScopeDecision(overflowPos, currentGen, true, base)

	a.scopeMu.Lock()
	posLen := a.posScopeCache.len()
	a.scopeMu.Unlock()
	if posLen != maxPositiveScopeCacheEntries {
		t.Fatalf("posScopeCache len = %d, want %d", posLen, maxPositiveScopeCacheEntries)
	}
	if _, hit := a.getScopeDecision(coldKey, currentGen, base); hit {
		t.Fatal("expected least-recently-used positive entry to be evicted at capacity")
	}
	if allowed, hit := a.getScopeDecision(hotKey, currentGen, base); !hit || !allowed {
		t.Fatalf("expected recently-used hot positive entry to survive eviction, got (allowed=%v, hit=%v)", allowed, hit)
	}
	if allowed, hit := a.getScopeDecision(overflowPos, currentGen, base); !hit || !allowed {
		t.Fatalf("expected newly inserted positive entry to hit, got (allowed=%v, hit=%v)", allowed, hit)
	}

	// Flood 5,000 negative/denied lookups for random atespace names; none of the
	// positive entries may be evicted, and negScopeCache stays strictly bounded.
	const floodCount = 5000
	for i := range floodCount {
		k := scopeCheckKey{kind: "jwt", user: "user:attacker", relation: RelationCanGet, scopeObj: fmt.Sprintf("atespace:rand-%d", i)}
		a.putScopeDecision(k, currentGen, false, base)
	}

	a.scopeMu.Lock()
	posLenAfterFlood := a.posScopeCache.len()
	negLenAfterFlood := a.negScopeCache.len()
	a.scopeMu.Unlock()
	if posLenAfterFlood != maxPositiveScopeCacheEntries {
		t.Fatalf("posScopeCache len = %d after negative flood, want %d", posLenAfterFlood, maxPositiveScopeCacheEntries)
	}
	if negLenAfterFlood != maxNegativeScopeCacheEntries {
		t.Fatalf("negScopeCache len = %d after %d negative inserts, want %d", negLenAfterFlood, floodCount, maxNegativeScopeCacheEntries)
	}
	if allowed, hit := a.getScopeDecision(hotKey, currentGen, base); !hit || !allowed {
		t.Fatalf("hot positive entry evicted by negative flood: (allowed=%v, hit=%v)", allowed, hit)
	}
	for i := 2; i < maxPositiveScopeCacheEntries; i++ {
		k := scopeCheckKey{kind: "jwt", user: fmt.Sprintf("user:pos-%d", i), relation: RelationCanGet, scopeObj: fmt.Sprintf("atespace:ns-%d", i)}
		if allowed, hit := a.getScopeDecision(k, currentGen, base); !hit || !allowed {
			t.Fatalf("positive entry %d unexpectedly evicted by negative flood", i)
		}
	}

	// Flipping an existing key from positive to negative removes it from posScopeCache.
	a.putScopeDecision(hotKey, currentGen, false, base)
	if allowed, hit := a.getScopeDecision(hotKey, currentGen, base); !hit || allowed {
		t.Fatalf("expected flipped key to read as negative hit, got (allowed=%v, hit=%v)", allowed, hit)
	}
	a.scopeMu.Lock()
	_, stillInPos := a.posScopeCache.entries[hotKey]
	a.scopeMu.Unlock()
	if stillInPos {
		t.Fatal("flipped key remained in posScopeCache after negative put")
	}
}

func TestAuthorizer_NegativeCheckFloodDoesNotEvictPositiveEntries(t *testing.T) {
	var tenantChecks atomic.Int32
	a := &Authorizer{
		cache: &checkCache{scopeTTL: time.Minute},
		checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
			if user == "user:tenant" && object == AtespaceObject("prod") {
				tenantChecks.Add(1)
				return true, nil
			}
			return false, nil
		},
	}

	tenantCtx := principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "tenant", Kind: principal.KindJWT})
	attackerCtx := principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "attacker", Kind: principal.KindJWT})

	// Warm legitimate tenant's positive scope entry.
	if err := a.Check(tenantCtx, RelationCanGet, AtespaceObject("prod")); err != nil {
		t.Fatalf("tenant Check failed: %v", err)
	}
	if got := tenantChecks.Load(); got != 1 {
		t.Fatalf("tenantChecks = %d, want 1", got)
	}

	// Attacker floods 5,000 denied checks against distinct atespaces.
	for i := range 5000 {
		err := a.Check(attackerCtx, RelationCanGet, AtespaceObject(fmt.Sprintf("probe-%d", i)))
		if apierror.Code(err) != codes.PermissionDenied {
			t.Fatalf("attacker check %d = %v, want PermissionDenied", i, err)
		}
	}

	// Legitimate tenant's positive entry must still be cached (0 additional checks).
	if err := a.Check(tenantCtx, RelationCanGet, AtespaceObject("prod")); err != nil {
		t.Fatalf("tenant Check after flood failed: %v", err)
	}
	if got := tenantChecks.Load(); got != 1 {
		t.Fatalf("tenantChecks after negative flood = %d, want 1 (positive cache entry was evicted)", got)
	}
}

func TestAuthorizer_StaleGenerationPutDoesNotOverwriteOrWipe(t *testing.T) {
	t.Run("direct_put_at_capacity", func(t *testing.T) {
		cache := &checkCache{scopeTTL: time.Minute}
		const (
			oldGen = uint64(5)
			newGen = uint64(6)
		)
		cache.generation.Store(newGen)
		a := &Authorizer{cache: cache}
		base := time.Now()

		// Fill posScopeCache to capacity with live gen=N+1 entries.
		targetKey := scopeCheckKey{kind: "jwt", user: "user:alice", relation: RelationCanGet, scopeObj: "atespace:ns-0"}
		a.putScopeDecision(targetKey, newGen, true, base)
		for i := 1; i < maxPositiveScopeCacheEntries; i++ {
			k := scopeCheckKey{kind: "jwt", user: fmt.Sprintf("user:u-%d", i), relation: RelationCanGet, scopeObj: "atespace:ns"}
			a.putScopeDecision(k, newGen, true, base)
		}

		// A late gen=N completion must NOT overwrite targetKey or wipe/evict any N+1 entry.
		a.putScopeDecision(targetKey, oldGen, false, base)
		staleOther := scopeCheckKey{kind: "jwt", user: "user:stale", relation: RelationCanGet, scopeObj: "atespace:other"}
		a.putScopeDecision(staleOther, oldGen, true, base)

		a.scopeMu.Lock()
		posLen := a.posScopeCache.len()
		negLen := a.negScopeCache.len()
		a.scopeMu.Unlock()
		if posLen != maxPositiveScopeCacheEntries {
			t.Fatalf("posScopeCache len = %d after stale put, want %d", posLen, maxPositiveScopeCacheEntries)
		}
		if negLen != 0 {
			t.Fatalf("negScopeCache len = %d after stale put, want 0", negLen)
		}
		if allowed, hit := a.getScopeDecision(targetKey, newGen, base); !hit || !allowed {
			t.Fatalf("targetKey at gen N+1 = (allowed=%v, hit=%v), want (true, true)", allowed, hit)
		}
		for i := 1; i < maxPositiveScopeCacheEntries; i++ {
			k := scopeCheckKey{kind: "jwt", user: fmt.Sprintf("user:u-%d", i), relation: RelationCanGet, scopeObj: "atespace:ns"}
			if allowed, hit := a.getScopeDecision(k, newGen, base); !hit || !allowed {
				t.Fatalf("live gen N+1 entry %d was wiped or evicted by stale gen N put", i)
			}
		}
	})

	t.Run("inflight_singleflight_completes_after_invalidate", func(t *testing.T) {
		cache := &checkCache{scopeTTL: time.Minute}
		oldStarted := make(chan struct{})
		releaseOld := make(chan struct{})
		var calls atomic.Int32

		a := &Authorizer{
			cache: cache,
			checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
				if calls.Add(1) == 1 {
					close(oldStarted)
					<-releaseOld
					return false, nil // stale gen=N result
				}
				return true, nil // fresh gen=N+1 result
			},
		}

		aliceCtx := principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "alice", Kind: principal.KindJWT})
		oldDone := make(chan error, 1)
		go func() {
			oldDone <- a.Check(aliceCtx, RelationCanGet, AtespaceObject("ns"))
		}()
		<-oldStarted

		// Policy mutation advances generation to N+1 and fresh check caches allow=true.
		cache.Invalidate()
		if err := a.Check(aliceCtx, RelationCanGet, AtespaceObject("ns")); err != nil {
			t.Fatalf("fresh gen N+1 Check failed: %v", err)
		}

		// Now let the stale gen=N flight finish with allow=false.
		close(releaseOld)
		if err := <-oldDone; apierror.Code(err) != codes.PermissionDenied {
			t.Fatalf("stale gen N Check = %v, want PermissionDenied", err)
		}

		// The gen=N+1 positive entry must still be intact (no additional checkRaw call).
		if err := a.Check(aliceCtx, RelationCanGet, AtespaceObject("ns")); err != nil {
			t.Fatalf("subsequent gen N+1 Check failed (overwritten by stale gen N?): %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("checkRaw calls = %d, want 2", got)
		}
	})
}

func TestAuthorizer_ContextCancellationAndDeadlineCodes(t *testing.T) {
	aliceCtx := principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "alice", Kind: principal.KindJWT})

	for _, withCache := range []bool{false, true} {
		name := "cache_disabled"
		var cache *checkCache
		if withCache {
			name = "cache_enabled"
			cache = &checkCache{scopeTTL: time.Minute}
		}
		t.Run(name, func(t *testing.T) {
			a := &Authorizer{
				cache: cache,
				checkRawOverride: func(ctx context.Context, user, relation, object string, grants ...*openfgav1.TupleKey) (bool, error) {
					return true, nil
				},
			}
			// Warm the cache when enabled so canceled/expired calls hit the warm path.
			if err := a.Check(aliceCtx, RelationCanUpdate, ActorObject("ns", "a1")); err != nil {
				t.Fatalf("warm Check failed: %v", err)
			}

			canceledCtx, cancel := context.WithCancel(aliceCtx)
			cancel()
			err := a.Check(canceledCtx, RelationCanUpdate, ActorObject("ns", "a1"))
			if apierror.Code(err) != codes.Canceled || !errors.Is(err, context.Canceled) {
				t.Errorf("canceled Check = %v (code %v), want Canceled", err, apierror.Code(err))
			}

			expiredCtx, cancelDeadline := context.WithDeadline(aliceCtx, time.Now().Add(-time.Second))
			defer cancelDeadline()
			err = a.Check(expiredCtx, RelationCanUpdate, ActorObject("ns", "a1"))
			if apierror.Code(err) != codes.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("expired Check = %v (code %v), want DeadlineExceeded", err, apierror.Code(err))
			}
		})
	}
}
