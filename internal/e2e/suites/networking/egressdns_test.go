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

package networking

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

// Actor DNS answered by the egress gateway (--doh-to-pep): the sandbox's DNS
// relay sends queries to the gateway, whose Envoy module decides each from
// the actor's EgressPolicy and resolves it. With
// --dns-egress-policy=enforce-in-atunnel the relay refuses the names the
// policy does not allow before that, and the gateway sees only the rest.
// These tests send DNS queries from inside the actor with the egress demo's
// /dns endpoint, so they see the DNS response code itself.

// dnsResult is the part of the egress demo's /dns response these tests read.
type dnsResult struct {
	Answered int            `json:"answered"`
	Timeouts int            `json:"timeouts"`
	Failed   int            `json:"failed"`
	RCodes   map[string]int `json:"rcodes"`
	Error    string         `json:"error"`
}

// only reports whether all count queries were answered with rcode.
func (r dnsResult) only(rcode string, count int) bool {
	return r.Answered == count && r.RCodes[rcode] == count && r.Timeouts == 0 && r.Failed == 0
}

// lookupInActor sends count DNS queries for name from inside the actor, one
// at a time.
func lookupInActor(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, name string, count int) dnsResult {
	t.Helper()
	payload := []byte(fmt.Sprintf(`{"name":%q,"count":%d}`, name, count))
	status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/dns", payload, notTransient)
	if status != http.StatusOK {
		t.Fatalf("POST /dns for %s returned HTTP %d: %s", name, status, body)
	}
	var result dnsResult
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatalf("decoding the /dns response %s: %v", body, err)
	}
	return result
}

// lookupInActorUntil repeats a single lookup of name until it is answered
// with rcode. A policy change reaches the gateway within the cache TTL, and a
// new actor's first connection can meet a gateway that has not seen it yet.
func lookupInActorUntil(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, name, rcode string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		result := lookupInActor(t, ctx, router, actorRef, name, 1)
		if result.only(rcode, 1) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lookup of %s by %s answered %+v, want %s", name, actorRef.Name, result, rcode)
		}
		t.Logf("lookup of %s answered %+v, want %s; retrying...", name, result, rcode)
		time.Sleep(time.Second)
	}
}

// requireDoHToPEP skips the test unless the install sends actor DNS to the
// egress gateway, and reports whether the gateway alone enforces the policy.
func requireDoHToPEP(t *testing.T, ctx context.Context) (policyInPEP bool) {
	t.Helper()
	mode, dohToPEP, err := e2e.DNSEgress(ctx)
	if err != nil {
		t.Fatalf("reading the DNS egress settings: %v", err)
	}
	if !dohToPEP {
		t.Skip("the install does not run --doh-to-pep")
	}
	return mode == egresspolicy.DNSEgressPolicyEnforceInPEP
}

// dnsActors resumes one actor whose policy allows the Services of the
// returned origin's namespace and one actor with no policy.
func dnsActors(t *testing.T, ctx context.Context, prefix string) (router *e2e.RouterClient, withPolicy, withoutPolicy resources.ActorRef, allowed string) {
	t.Helper()
	origin := egressHTTPTarget()
	target := e2e.DeployServerPod(t, ctx, origin)
	allowed = fmt.Sprintf("%s.%s.svc.cluster.local", origin.Name, target.Namespace)
	wildcard := fmt.Sprintf("*.%s.svc.cluster.local", target.Namespace)

	_, policyActor, _ := createAndResumeActorWithEgress(t, ctx, prefix+"-policy", e2e.EgressFixture(), e2e.EgressAllowHTTP(wildcard))
	_, bareActor, _ := createAndResumeActorWithEgress(t, ctx, prefix+"-nopolicy", e2e.EgressFixture())
	router = mustRouterClient(t, ctx)
	t.Cleanup(func() { router.Close() })
	withPolicy = resources.ActorRef{Atespace: networkingAtespace, Name: policyActor}
	withoutPolicy = resources.ActorRef{Atespace: networkingAtespace, Name: bareActor}
	waitForActorRoute(t, ctx, router, withPolicy)
	waitForActorRoute(t, ctx, router, withoutPolicy)
	return router, withPolicy, withoutPolicy, allowed
}

const unlistedDNSName = "unlisted.example.com"

// TestActorDNSAnsweredByEgressPEP: a name resolves only when the actor's
// EgressPolicy allows it. Any other name, and every name for an actor with
// no policy, is answered NXDOMAIN. This holds whichever side enforces the
// policy, and with the gateway's policy cache on or off.
func TestActorDNSAnsweredByEgressPEP(t *testing.T) {
	ctx := context.Background()
	requireDoHToPEP(t, ctx)
	router, withPolicy, withoutPolicy, allowed := dnsActors(t, ctx, "dns-pep")

	lookupInActorUntil(t, ctx, router, withPolicy, allowed, "Success")
	const burst = 20
	if got := lookupInActor(t, ctx, router, withPolicy, allowed, burst); !got.only("Success", burst) {
		t.Errorf("lookups of the allowed name %s = %+v, want %d NOERROR answers", allowed, got, burst)
	}
	if got := lookupInActor(t, ctx, router, withPolicy, unlistedDNSName, burst); !got.only("NameError", burst) {
		t.Errorf("lookups of the unlisted name %s = %+v, want %d NXDOMAIN answers", unlistedDNSName, got, burst)
	}

	lookupInActorUntil(t, ctx, router, withoutPolicy, allowed, "NameError")
	if got := lookupInActor(t, ctx, router, withoutPolicy, allowed, burst); !got.only("NameError", burst) {
		t.Errorf("lookups of %s by an actor with no policy = %+v, want %d NXDOMAIN answers", allowed, got, burst)
	}

	// The name still reaches the origin end to end, through Go's resolver.
	url := "http://" + allowed + "/healthz"
	if status, body := fetchThroughEgressActorUntil(t, ctx, router, withPolicy, url, reached); status != http.StatusOK {
		t.Errorf("fetch of %s returned HTTP %d, want 200; body: %s", url, status, body)
	}
}

// TestActorDNSFreshPolicySkipsExtProc: once the gateway holds an entry for an
// actor, its DNS queries are answered inside Envoy with no ext_proc call until
// the entry expires. That includes an actor with no policy, whose entry is an
// empty policy. With the cache disabled no query is answered from an entry
// and every query calls ext_proc.
//
// When the relay enforces the policy, the names it refuses never reach the
// gateway.
//
// The counters are the gateway's totals, so other actors resolving names at
// the same time add to them. The bounds leave room for that.
func TestActorDNSFreshPolicySkipsExtProc(t *testing.T) {
	ctx := context.Background()
	policyInPEP := requireDoHToPEP(t, ctx)
	dataplane := e2e.CurrentAtenetDataplane()
	// A dataplane without Envoy's counters reports -1.
	if dataplane.EgressRequestStats("", "").EgressPolicyHits < 0 {
		t.Skip("only the Envoy dataplane reports DNS counters")
	}
	ttl, err := e2e.EgressDNSCacheTTL(ctx)
	if err != nil {
		t.Fatalf("reading the egress DNS cache TTL: %v", err)
	}
	router, withPolicy, withoutPolicy, allowed := dnsActors(t, ctx, "dns-fresh")

	// Sequential lookups take about a millisecond each, so the burst ends
	// well inside the shortest TTL an install can set (1s) after the warm-up.
	const burst = 200
	for _, tc := range []struct {
		desc  string
		actor resources.ActorRef
		name  string
		rcode string
	}{
		{"an allowed name", withPolicy, allowed, "Success"},
		{"an unlisted name", withPolicy, unlistedDNSName, "NameError"},
		{"an actor with no policy", withoutPolicy, allowed, "NameError"},
	} {
		lookupInActorUntil(t, ctx, router, tc.actor, tc.name, tc.rcode)
		// One more warm-up: the retry above may have ended on the answer
		// that created the entry, on a connection that was just opened.
		lookupInActor(t, ctx, router, tc.actor, tc.name, 1)

		beforeScrape, err := dataplane.ScrapeMetrics(ctx)
		if err != nil {
			t.Fatalf("scraping egress metrics: %v", err)
		}
		result := lookupInActor(t, ctx, router, tc.actor, tc.name, burst)
		afterScrape, err := dataplane.ScrapeMetrics(ctx)
		if err != nil {
			t.Fatalf("scraping egress metrics: %v", err)
		}
		if !result.only(tc.rcode, burst) {
			t.Errorf("%s: lookups = %+v, want %d %s answers", tc.desc, result, burst, tc.rcode)
		}
		stats := e2e.ParseEgressDNSStats(afterScrape).Sub(e2e.ParseEgressDNSStats(beforeScrape))
		t.Logf("%s, cache TTL %v: %d lookups changed the gateway's counters by %+v", tc.desc, ttl, burst, stats)

		if !policyInPEP && tc.rcode == "NameError" {
			// Each of these lookups that reached the gateway would add one.
			if limit := burst / 10; stats.Blocked > limit || stats.CacheHits > limit {
				t.Errorf("%s: the gateway blocked %d queries and answered %d from its cache, want at most %d: the relay refuses these names itself",
					tc.desc, stats.Blocked, stats.CacheHits, limit)
			}
			continue
		}
		if ttl == 0 {
			if stats.CacheHits != 0 {
				t.Errorf("%s: dns_cache_hit rose by %d with the cache disabled, want 0", tc.desc, stats.CacheHits)
			}
			// A disabled cache counts neither hits nor misses, as in the
			// egress PEP filter.
			if stats.IdentityExtProcCalls < burst {
				t.Errorf("%s: stats = %+v, want every one of the %d lookups to call ext_proc", tc.desc, stats, burst)
			}
			continue
		}
		if stats.CacheHits < burst {
			t.Errorf("%s: dns_cache_hit rose by %d, want at least %d", tc.desc, stats.CacheHits, burst)
		}
		// Each of these lookups that called ext_proc would add one. What
		// remains is other actors' CONNECTs and cache refreshes.
		if limit := burst / 10; stats.IdentityExtProcCalls > limit || stats.CacheMisses > limit {
			t.Errorf("%s: %d lookups inside the TTL came with %d ext_proc calls and %d misses, want at most %d of each",
				tc.desc, burst, stats.IdentityExtProcCalls, stats.CacheMisses, limit)
		}
	}
}
