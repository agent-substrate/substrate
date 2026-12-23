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

package router

import (
	"encoding/json"
	"testing"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

const (
	dynamicModulesFilter = "envoy.filters.http.dynamic_modules"
	dohModuleFilter      = "envoy_substrate_egress_doh"
	pepModuleFilter      = "envoy_substrate_egress_pep"
	policyStoreFilter    = "envoy_substrate_egress_policy_store"
)

// moduleFilterConfig decodes the filter_config JSON of a dynamic module
// filter, or returns nil when it has none.
func moduleFilterConfig(t *testing.T, filter node) map[string]any {
	t.Helper()
	raw := str(child(child(filter, "typed_config"), "filter_config"), "value")
	if raw == "" {
		return nil
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("filter_config %q is not JSON: %v", raw, err)
	}
	return cfg
}

// moduleFilterIndexes returns the positions of the dynamic module filters
// named filterName in filters.
func moduleFilterIndexes(filters []node, filterName string) []int {
	var at []int
	for i, f := range filters {
		if str(f, "name") == dynamicModulesFilter && str(child(f, "typed_config"), "filter_name") == filterName {
			at = append(at, i)
		}
	}
	return at
}

// The DoH filter answers actor DNS in two places on the outer chain. The
// lookup stage has to run before ext_proc, or a fresh store entry would not
// save the callout, and after the identity is in filter state, or it has no
// key to look up. The answer stage has to run after the store filter, whose
// policy it answers from, and before anything that expects a CONNECT.
func TestEgressManifestsAnswerDNSAroundTheConnectLeg(t *testing.T) {
	tree := bootstrapTree(t)
	outer := outerChain(t, tree)
	_, extProcAt, filters := extProcOf(outer)
	if extProcAt < 0 {
		t.Fatalf("chain %q has no ext_proc filter", extproc.EgressFilterChainName)
	}
	storeAt := moduleFilterIndexes(filters, policyStoreFilter)
	if len(storeAt) != 1 {
		t.Fatalf("chain %q has %d %s filters, want 1", extproc.EgressFilterChainName, len(storeAt), policyStoreFilter)
	}
	dohAt := moduleFilterIndexes(filters, dohModuleFilter)
	if len(dohAt) != 2 {
		t.Fatalf("chain %q has %d %s filters, want a lookup and an answer stage", extproc.EgressFilterChainName, len(dohAt), dohModuleFilter)
	}
	lookupAt, answerAt := dohAt[0], dohAt[1]
	if got := moduleFilterConfig(t, filters[lookupAt])["stage"]; got != "lookup" {
		t.Errorf("first %s filter has stage %v, want lookup", dohModuleFilter, got)
	}
	if got := moduleFilterConfig(t, filters[answerAt])["stage"]; got != "answer" {
		t.Errorf("second %s filter has stage %v, want answer", dohModuleFilter, got)
	}

	identityAt := -1
	for i, f := range filters {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			if str(v, "object_key") == "dev.ate.actor.identity" {
				identityAt = i
			}
		}
	}
	if identityAt < 0 || identityAt > lookupAt {
		t.Errorf("the lookup stage at [%d] runs before dev.ate.actor.identity is set at [%d]; it would never find an actor", lookupAt, identityAt)
	}
	if lookupAt > extProcAt {
		t.Errorf("the lookup stage at [%d] runs after ext_proc at [%d]; every DNS query would call out", lookupAt, extProcAt)
	}
	if answerAt < storeAt[0] {
		t.Errorf("the answer stage at [%d] runs before %s at [%d]; it would find no policy for the stream", answerAt, policyStoreFilter, storeAt[0])
	}
	// The answer stage always replies to a DNS query. Whatever follows it
	// was written for a CONNECT and must not see one.
	for i, f := range filters[:answerAt] {
		if i > storeAt[0] {
			t.Errorf("%s at [%d] runs between the store filter and the answer stage; it would see a DNS query", str(f, "name"), i)
		}
	}

	// No other chain is reachable by an actor's DNS query.
	for _, lc := range allChains(tree) {
		if str(lc.chain, "name") == extproc.EgressFilterChainName {
			continue
		}
		if at := moduleFilterIndexes(list(hcm(lc.chain), "http_filters"), dohModuleFilter); len(at) != 0 {
			t.Errorf("chain %q has a %s filter; only the outer chain carries DNS queries", str(lc.chain, "name"), dohModuleFilter)
		}
	}
}

// DNS and MITM requests read the same store entries, so their defaults must
// agree: --egress-pep-cache-ttl patches both from one value.
func TestEgressManifestsDNSLookupSharesThePEPCacheSetting(t *testing.T) {
	tree := bootstrapTree(t)
	outerFilters := list(hcm(outerChain(t, tree)), "http_filters")
	dohAt := moduleFilterIndexes(outerFilters, dohModuleFilter)
	if len(dohAt) == 0 {
		t.Fatalf("chain %q has no %s filter", extproc.EgressFilterChainName, dohModuleFilter)
	}
	lookup := moduleFilterConfig(t, outerFilters[dohAt[0]])

	mitm := byName(list(mitmListener(t, tree), "filter_chains"), extproc.EgressTLSMITMFilterChainName)
	mitmFilters := list(hcm(mitm), "http_filters")
	pepAt := moduleFilterIndexes(mitmFilters, pepModuleFilter)
	if len(pepAt) != 1 {
		t.Fatalf("chain %q has %d %s filters, want 1", extproc.EgressTLSMITMFilterChainName, len(pepAt), pepModuleFilter)
	}
	pep := moduleFilterConfig(t, mitmFilters[pepAt[0]])

	const key = "cache_ttl"
	if lookup[key] == nil || lookup[key] != pep[key] {
		t.Errorf("%s: DNS lookup stage has %v, PEP filter has %v; they must match", key, lookup[key], pep[key])
	}
}
