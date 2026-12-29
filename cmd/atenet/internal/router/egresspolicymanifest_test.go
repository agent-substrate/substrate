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
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

// These tests pin the egress manifest to the Go constants the handler
// dispatches on and answers with. A chain renamed on one side only fails
// closed at runtime, and nothing else in the tree would catch it.

const (
	extProcFilter                  = "envoy.filters.http.ext_proc"
	compositeFilter                = "envoy.filters.http.composite"
	setFilterStateFilter           = "envoy.filters.http.set_filter_state"
	extProcServerCluster           = "ext_proc_server"
	passthroughForwardProxyCluster = "egress_forward_proxy_passthrough"
	tcpForwardProxyCluster         = "egress_forward_proxy_tcp"
	forwardProxyFilter             = "envoy.filters.http.dynamic_forward_proxy"
	dfpClusterType                 = "envoy.clusters.dynamic_forward_proxy"
)

// requestLegs are the chains that decide per request and answer with a dial.
var requestLegs = []string{extproc.EgressCleartextFilterChainName, extproc.EgressTLSMITMFilterChainName}

type node = map[string]any

// bootstrapTree parses the envoy.yaml of the atenet-egress ConfigMap in
// egressManifest as a generic tree; the assertions read a few leaves scattered
// across it.
func bootstrapTree(t *testing.T) node {
	t.Helper()
	var tree node
	if err := yaml.Unmarshal([]byte(envoyConfig(t)), &tree); err != nil {
		t.Fatalf("parsing envoy.yaml of %s: %v", egressManifest, err)
	}
	return tree
}

func list(n node, key string) []node {
	raw, _ := n[key].([]any)
	out := make([]node, 0, len(raw))
	for _, item := range raw {
		if m, ok := item.(node); ok {
			out = append(out, m)
		}
	}
	return out
}

func child(n node, key string) node {
	m, _ := n[key].(node)
	return m
}

func str(n node, key string) string {
	s, _ := n[key].(string)
	return s
}

func strs(n node, key string) []string {
	raw, _ := n[key].([]any)
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func listeners(tree node) []node { return list(child(tree, "static_resources"), "listeners") }

func clusters(tree node) []node { return list(child(tree, "static_resources"), "clusters") }

func byName(items []node, name string) node {
	for _, item := range items {
		if str(item, "name") == name {
			return item
		}
	}
	return nil
}

// hcm returns the http_connection_manager's typed_config of a filter chain, or
// nil when the chain has none (a tcp_proxy chain).
func hcm(chain node) node {
	for _, f := range list(chain, "filters") {
		if str(f, "name") == "envoy.filters.network.http_connection_manager" {
			return child(f, "typed_config")
		}
	}
	return nil
}

// filterIndex returns the position of the named filter in filters, or -1.
func filterIndex(filters []node, name string) int {
	for i, f := range filters {
		if str(f, "name") == name {
			return i
		}
	}
	return -1
}

// allChains returns every filter chain in the bootstrap with the listener it
// belongs to.
func allChains(tree node) []struct{ listener, chain node } {
	var out []struct{ listener, chain node }
	for _, l := range listeners(tree) {
		for _, c := range list(l, "filter_chains") {
			out = append(out, struct{ listener, chain node }{l, c})
		}
	}
	return out
}

// filterStateWriters returns every set_filter_state entry anywhere in the
// bootstrap that writes key. Only object_key counts; access-log reads do not.
func filterStateWriters(v any, key string) []node {
	var found []node
	switch t := v.(type) {
	case map[string]any:
		if str(t, "object_key") == key {
			found = append(found, t)
		}
		for _, sub := range t {
			found = append(found, filterStateWriters(sub, key)...)
		}
	case []any:
		for _, sub := range t {
			found = append(found, filterStateWriters(sub, key)...)
		}
	}
	return found
}

// outerChain returns the egress listener's CONNECT chain.
func outerChain(t *testing.T, tree node) node {
	t.Helper()
	outer := byName(list(byName(listeners(tree), "egress"), "filter_chains"), extproc.EgressFilterChainName)
	if outer == nil {
		t.Fatalf("no %q chain on the egress listener", extproc.EgressFilterChainName)
	}
	return outer
}

// Every chain that calls ext_proc must be one the handler knows as an egress
// leg, and the manifest must have exactly the legs its topology implies.
func TestEgressManifestsNameEveryExtProcChain(t *testing.T) {
	want := []string{extproc.EgressFilterChainName, extproc.EgressTLSMITMFilterChainName, extproc.EgressCleartextFilterChainName}
	var got []string
	for _, lc := range allChains(bootstrapTree(t)) {
		if cfg, _, _ := extProcOf(lc.chain); cfg == nil {
			continue
		}
		name := str(lc.chain, "name")
		if !extproc.IsEgressFilterChain(name) {
			t.Errorf("listener %q has a filter chain %q that calls ext_proc but is not a chain the egress handler serves; its callouts would be refused", str(lc.listener, "name"), name)
		}
		got = append(got, name)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("ext_proc-calling filter chains = %v, want %v", got, want)
	}
}

// On the MITM leg a WebSocket handshake has the first route, to a cluster that
// speaks only HTTP/1.1: on an HTTP/2 upstream connection Envoy sends the
// handshake as an extended CONNECT, which an origin that did not enable it
// refuses. The cluster otherwise matches egress_forward_proxy.
func TestEgressManifestsSendWebSocketUpstreamOverHTTP1(t *testing.T) {
	tree := bootstrapTree(t)
	chains := list(mitmListener(t, tree), "filter_chains")
	var routes []node
	for _, vh := range list(child(hcm(byName(chains, extproc.EgressTLSMITMFilterChainName)), "route_config"), "virtual_hosts") {
		routes = append(routes, list(vh, "routes")...)
	}
	if len(routes) == 0 || !matchesWebSocket(child(routes[0], "match")) {
		t.Fatalf("chain %q's first route does not match a WebSocket handshake; a route ahead of it could send the handshake to an HTTP/2 upstream", extproc.EgressTLSMITMFilterChainName)
	}
	all := clusters(tree)
	name := str(child(routes[0], "route"), "cluster")
	cluster := byName(all, name)
	if cluster == nil {
		t.Fatalf("the WebSocket route goes to cluster %q, which does not exist", name)
	}
	options := child(child(cluster, "typed_extension_protocol_options"), "envoy.extensions.upstreams.http.v3.HttpProtocolOptions")
	explicit := child(options, "explicit_http_config")
	if _, http1 := explicit["http_protocol_options"]; !http1 || len(explicit) != 1 {
		t.Errorf("cluster %q is not limited to HTTP/1.1: explicit_http_config = %s", name, mustJSON(t, explicit))
	}
	base := byName(all, "egress_forward_proxy")
	for _, key := range []string{"cluster_type", "circuit_breakers", "transport_socket"} {
		if want, got := mustJSON(t, child(base, key)), mustJSON(t, child(cluster, key)); want != got || want == "null" {
			t.Errorf("cluster %q %s = %s, want egress_forward_proxy's %s", name, key, got, want)
		}
	}
}

// Every cluster that opens TLS to an origin reads its roots from one SDS
// resource, on its client certificate socket too. ate-setup points that
// resource at an operator's bundle, and a socket with roots of its own would
// not follow it.
func TestEgressManifestOriginClustersShareUpstreamRoots(t *testing.T) {
	const resource = "egress_upstream_validation_context"
	checked := 0
	for _, cluster := range clusters(bootstrapTree(t)) {
		tls := child(child(cluster, "transport_socket"), "typed_config")
		if str(child(cluster, "cluster_type"), "name") != "envoy.clusters.dynamic_forward_proxy" || tls == nil {
			continue
		}
		checked++
		sockets := []node{tls}
		for _, match := range list(cluster, "transport_socket_matches") {
			sockets = append(sockets, child(child(match, "transport_socket"), "typed_config"))
		}
		for _, socket := range sockets {
			// The validation context is a oneof, so a socket that names the
			// SDS resource has no roots of its own.
			common := child(socket, "common_tls_context")
			if got := str(child(common, "validation_context_sds_secret_config"), "name"); got != resource {
				t.Errorf("cluster %q common_tls_context = %s, want the %s SDS validation context", str(cluster, "name"), mustJSON(t, common), resource)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no forward proxy cluster has a TLS transport socket")
	}
}

// matchesWebSocket reports whether a route match requires an Upgrade header
// naming websocket, compared the way Envoy's router compares it.
func matchesWebSocket(match node) bool {
	for _, h := range list(match, "headers") {
		sm := child(h, "string_match")
		if ignoreCase, _ := sm["ignore_case"].(bool); ignoreCase && str(h, "name") == "upgrade" && str(sm, "exact") == "websocket" {
			return true
		}
	}
	return false
}

// extProcOf returns the ext_proc filter config of a chain's HCM and its index
// among the http_filters, or nil and -1.
func extProcOf(chain node) (node, int, []node) {
	filters := list(hcm(chain), "http_filters")
	if i := filterIndex(filters, extProcFilter); i >= 0 {
		return child(filters[i], "typed_config"), i, filters
	}
	for i, f := range filters {
		if str(f, "name") != compositeFilter {
			continue
		}
		for _, m := range list(child(child(child(f, "typed_config"), "matcher"), "matcher_list"), "matchers") {
			inner := child(child(child(child(m, "on_match"), "action"), "typed_config"), "typed_config")
			if str(inner, "name") == extProcFilter {
				return child(inner, "typed_config"), i, filters
			}
		}
	}
	return nil, -1, filters
}

// Every ext_proc in the egress gateway fails closed, talks to the co-located
// sidecar, asks for the attributes its leg reads, and can rewrite nothing that
// routes. A missing attribute reads as "absent" and denies every request.
func TestEgressManifestsExtProcFilters(t *testing.T) {
	required := map[string][]string{
		extproc.EgressFilterChainName:          {extproc.FilterChainNameAttribute},
		extproc.EgressCleartextFilterChainName: {extproc.FilterChainNameAttribute, extproc.ActorIdentityFilterStateAttribute, extproc.ActorUIDFilterStateAttribute, extproc.ConnectAuthorityFilterStateAttribute},
		extproc.EgressTLSMITMFilterChainName:   {extproc.FilterChainNameAttribute, extproc.ActorIdentityFilterStateAttribute, extproc.ActorUIDFilterStateAttribute, extproc.ConnectAuthorityFilterStateAttribute, extproc.RequestedServerNameAttribute},
	}
	prefixes := map[string]string{} // stat_prefix -> chain
	for _, lc := range allChains(bootstrapTree(t)) {
		name := str(lc.chain, "name")
		attrs, isLeg := required[name]
		if !isLeg {
			continue
		}
		cfg, i, filters := extProcOf(lc.chain)
		if cfg == nil {
			t.Errorf("chain %q has no ext_proc filter", name)
			continue
		}
		if got := str(child(child(cfg, "grpc_service"), "envoy_grpc"), "cluster_name"); got != extProcServerCluster {
			t.Errorf("chain %q ext_proc calls cluster %q, want %q", name, got, extProcServerCluster)
		}
		if allow, _ := cfg["failure_mode_allow"].(bool); allow {
			t.Errorf("chain %q ext_proc has failure_mode_allow: true; a sidecar outage would let every request through", name)
		}
		if prefix := str(cfg, "stat_prefix"); prefix == "" {
			t.Errorf("chain %q ext_proc has no stat_prefix; its failures would be indistinguishable from the other legs'", name)
		} else if other, seen := prefixes[prefix]; seen {
			t.Errorf("chain %q ext_proc reuses stat_prefix %q of chain %q; their stats would be summed", name, prefix, other)
		} else {
			prefixes[prefix] = name
		}
		got := strs(cfg, "request_attributes")
		for _, attr := range attrs {
			if !slices.Contains(got, attr) {
				t.Errorf("chain %q ext_proc does not request %q; the handler would read it as absent and deny", name, attr)
			}
		}
		// The decision has to come before the request is routed, and
		// before dynamic_forward_proxy resolves the Host it names.
		for _, later := range []string{"envoy.filters.http.dynamic_forward_proxy", "envoy.filters.http.router"} {
			if j := filterIndex(filters, later); j >= 0 && j < i {
				t.Errorf("chain %q runs %s before ext_proc", name, later)
			}
		}
		// No leg rewrites routing: the name that was policed is the
		// name that is dialed.
		rules := child(cfg, "mutation_rules")
		if isError, _ := rules["disallow_is_error"].(bool); !isError {
			t.Errorf("chain %q ext_proc does not set mutation_rules.disallow_is_error", name)
		}
		routing, _ := rules["allow_all_routing"].(bool)
		system, _ := rules["disallow_system"].(bool)
		if !system || routing {
			t.Errorf("chain %q ext_proc may rewrite routing headers (disallow_system=%v allow_all_routing=%v)", name, system, routing)
		}
		// Every leg answers with metadata in the egress namespace, the
		// CONNECT leg's dialed port or a request leg's dial, and Envoy
		// drops metadata from a namespace the filter does not admit.
		admitted := strs(child(child(cfg, "metadata_options"), "receiving_namespaces"), "untyped")
		if !slices.Contains(admitted, extproc.EgressMetadataNamespace) {
			t.Errorf("chain %q ext_proc does not admit dynamic metadata in %q; its answer would be dropped", name, extproc.EgressMetadataNamespace)
		}
	}
}

// The identity and the dialed authority cross the inner hop as filter state
// shared with the upstream; nothing else carries them.
func TestEgressManifestsShareIdentityWithTheInnerListener(t *testing.T) {
	var identity, authority node
	for _, f := range list(hcm(outerChain(t, bootstrapTree(t))), "http_filters") {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			switch str(v, "object_key") {
			case extproc.ActorIdentityFilterStateKey:
				identity = v
			case extproc.ConnectAuthorityFilterStateKey:
				authority = v
			}
		}
	}
	if identity == nil {
		t.Fatalf("the egress chain never sets %s", extproc.ActorIdentityFilterStateKey)
	}
	if got := str(identity, "shared_with_upstream"); got == "" {
		t.Errorf("%s is not shared with upstream; the inner legs would see no actor", extproc.ActorIdentityFilterStateKey)
	}
	// The dialed port rides along the same way; without it the request
	// legs cannot enforce a rule's ports.
	if authority == nil {
		t.Fatalf("the egress chain never sets %s", extproc.ConnectAuthorityFilterStateKey)
	}
	if got := str(authority, "shared_with_upstream"); got == "" {
		t.Errorf("%s is not shared with upstream; the inner legs would see no dialed port", extproc.ConnectAuthorityFilterStateKey)
	}
}

// http_inspector steers HTTP/1.0 onto the cleartext chain; the codec has to
// accept it there, or those requests fail before any filter runs, unlogged.
func TestEgressManifestsCleartextAcceptsHTTP10(t *testing.T) {
	for _, lc := range allChains(bootstrapTree(t)) {
		if str(lc.chain, "name") != extproc.EgressCleartextFilterChainName {
			continue
		}
		if ok, _ := child(hcm(lc.chain), "http_protocol_options")["accept_http_10"].(bool); !ok {
			t.Errorf("%s does not accept HTTP/1.0", extproc.EgressCleartextFilterChainName)
		}
	}
}

// A connection no tunnel holds keeps its inner pool alive until the idle
// timeout, which must not be disabled.
func TestEgressManifestsTimeOutIdleInnerConnections(t *testing.T) {
	tree := bootstrapTree(t)
	internal := 0
	for _, cluster := range clusters(tree) {
		if !strings.Contains(mustJSON(t, cluster), `"server_listener_name"`) {
			continue
		}
		internal++
		tcp := child(child(cluster, "typed_extension_protocol_options"), "envoy.extensions.upstreams.tcp.v3.TcpProtocolOptions")
		if got := str(tcp, "idle_timeout"); got == "" || strings.Trim(got, "0.s") == "" {
			t.Errorf("internal cluster %q idle_timeout is %q; want a non-zero timeout so a pool its tunnel left behind is freed", str(cluster, "name"), got)
		}
	}
	if internal == 0 {
		t.Fatal("no cluster targets an internal listener")
	}
}

// dialMatchOf returns the dial a route's match requires, or "" when it
// requires none.
func dialMatchOf(match node) string {
	for _, m := range list(match, "dynamic_metadata") {
		if str(m, "filter") != extproc.EgressMetadataNamespace {
			continue
		}
		if segs := list(m, "path"); len(segs) != 1 || str(segs[0], "key") != extproc.EgressDialKey {
			continue
		}
		return str(child(child(m, "value"), "string_match"), "exact")
	}
	return ""
}

// requiresDialHost reports whether a route matches only when the answer
// carries the name to dial.
func requiresDialHost(match node) bool {
	for _, m := range list(match, "dynamic_metadata") {
		if str(m, "filter") != extproc.EgressMetadataNamespace {
			continue
		}
		if segs := list(m, "path"); len(segs) != 1 || str(segs[0], "key") != extproc.EgressDialHostKey {
			continue
		}
		if present, _ := child(m, "value")["present_match"].(bool); present {
			return true
		}
	}
	return false
}

// autoSNIAndSAN reports whether a cluster takes the SNI and the certificate
// check from the request's Host.
func autoSNIAndSAN(cluster node) bool {
	for _, v := range child(cluster, "typed_extension_protocol_options") {
		m, ok := v.(node)
		if !ok {
			continue
		}
		up := child(m, "upstream_http_protocol_options")
		sni, _ := up["auto_sni"].(bool)
		san, _ := up["auto_san_validation"].(bool)
		return sni && san
	}
	return false
}

// A request leg's answer picks its route: every route matches dial=name and
// there is no default, so a request the sidecar did not answer for has no
// route. The route goes to a dynamic forward proxy cluster, and only with the
// answered name it dials. On the MITM leg it re-originates TLS and verifies
// the origin against the Host; on the cleartext leg it does not wrap the
// actor's plaintext.
func TestEgressManifestsRequestLegsRouteByTheDial(t *testing.T) {
	tree := bootstrapTree(t)
	all := clusters(tree)
	for _, lc := range allChains(tree) {
		name := str(lc.chain, "name")
		if !slices.Contains(requestLegs, name) {
			continue
		}
		routes := 0
		for _, vh := range list(child(hcm(lc.chain), "route_config"), "virtual_hosts") {
			for _, r := range list(vh, "routes") {
				clusterName := str(child(r, "route"), "cluster")
				cluster := byName(all, clusterName)
				if cluster == nil {
					t.Errorf("chain %q routes to cluster %q, which does not exist", name, clusterName)
					continue
				}
				routes++
				if dial := dialMatchOf(child(r, "match")); dial != extproc.EgressDialName {
					t.Errorf("chain %q has a route to %q matching dial=%q, want %q; a request the sidecar did not answer for would take it", name, clusterName, dial, extproc.EgressDialName)
				}
				if got := str(child(cluster, "cluster_type"), "name"); got != dfpClusterType {
					t.Errorf("chain %q sends dial=name to %q of type %q, want a dynamic forward proxy", name, clusterName, got)
				}
				if !requiresDialHost(child(r, "match")) {
					t.Errorf("chain %q sends dial=name to %q without requiring %s:%s; an answer without the name would dial the Host's port", name, clusterName, extproc.EgressMetadataNamespace, extproc.EgressDialHostKey)
				}
				tls := cluster["transport_socket"] != nil
				if name == extproc.EgressTLSMITMFilterChainName && (!tls || !autoSNIAndSAN(cluster)) {
					t.Errorf("chain %q routes to %q, which does not re-originate TLS with the SNI and certificate check taken from the Host", name, clusterName)
				}
				if name == extproc.EgressCleartextFilterChainName && tls {
					t.Errorf("chain %q routes to %q, which wraps the actor's plaintext in TLS", name, clusterName)
				}
			}
		}
		if routes == 0 {
			t.Errorf("chain %q has no route for dial=%s", name, extproc.EgressDialName)
		}
	}
}

// Each request leg dials the name its answer carries, on the port the actor
// dialed: a set_filter_state between ext_proc and the forward proxy filter
// copies the answer into the dynamic host, which the forward proxy cluster
// dials in place of the Host. Without it, the cluster dials a port in the Host
// that no rule checked. The filter resolves that same entry ahead of the
// cluster only with allow_dynamic_host_from_filter_state; without it, it
// resolves the Host as sent, into the DNS cache all actors share.
func TestEgressManifestsRequestLegsDialTheAnsweredName(t *testing.T) {
	tree := bootstrapTree(t)
	// The CONNECT chain sets it too, for the tcp route.
	if writers := filterStateWriters(tree, extproc.UpstreamDynamicHostFilterStateKey); len(writers) != len(requestLegs)+1 {
		t.Errorf("%s is set by %d filters, want one per request leg and one on the CONNECT chain", extproc.UpstreamDynamicHostFilterStateKey, len(writers))
	}
	for _, leg := range requestLegs {
		chain := byName(list(mitmListener(t, tree), "filter_chains"), leg)
		if chain == nil {
			t.Fatalf("no %q chain on mitm_listener", leg)
		}
		_, extProcAt, filters := extProcOf(chain)
		forwardProxyAt := filterIndex(filters, "envoy.filters.http.dynamic_forward_proxy")
		if forwardProxyAt < 0 {
			t.Errorf("chain %q has no dynamic_forward_proxy filter", leg)
			continue
		}
		if allow, _ := child(filters[forwardProxyAt], "typed_config")["allow_dynamic_host_from_filter_state"].(bool); !allow {
			t.Errorf("chain %q's dynamic_forward_proxy resolves the Host as sent, not %s, so every port and spelling of a Host takes a DNS cache slot", leg, extproc.UpstreamDynamicHostFilterStateKey)
		}
		var entry node
		at := -1
		for i, f := range filters {
			if str(f, "name") != setFilterStateFilter {
				continue
			}
			for _, v := range list(child(f, "typed_config"), "on_request_headers") {
				if str(v, "object_key") == extproc.UpstreamDynamicHostFilterStateKey {
					entry, at = v, i
				}
			}
		}
		if at < 0 {
			t.Errorf("chain %q does not set %s", leg, extproc.UpstreamDynamicHostFilterStateKey)
			continue
		}
		if at < extProcAt || at > forwardProxyAt {
			t.Errorf("chain %q sets %s at http_filters[%d], want it between ext_proc at [%d] and dynamic_forward_proxy at [%d]", leg, extproc.UpstreamDynamicHostFilterStateKey, at, extProcAt, forwardProxyAt)
		}
		if got := str(child(child(entry, "format_string"), "text_format_source"), "inline_string"); got != extproc.EgressDialHostFormat {
			t.Errorf("chain %q sets %s from %q, want %q", leg, extproc.UpstreamDynamicHostFilterStateKey, got, extproc.EgressDialHostFormat)
		}
	}
}

// The MITM leg copies the answered client certificate name into the filter
// state Envoy's upstream certificate selector reads, as a hashable value so
// requests with different certificates never share an upstream connection.
// Every cluster it routes to picks a client certificate socket on that name,
// fetches the certificate over SDS, and never resumes a TLS session, which
// would skip the certificate.
func TestEgressManifestsPresentTheAnsweredClientCertificate(t *testing.T) {
	tree := bootstrapTree(t)
	writers := filterStateWriters(tree, extproc.ClientCertFilterStateKey)
	if len(writers) != 1 {
		t.Fatalf("%s is set by %d filters, want one, on the %s chain", extproc.ClientCertFilterStateKey, len(writers), extproc.EgressTLSMITMFilterChainName)
	}
	w := writers[0]
	if got := str(w, "factory_key"); got != "envoy.hashable_string" {
		t.Errorf("%s factory_key = %q, want envoy.hashable_string so it splits connection pools", extproc.ClientCertFilterStateKey, got)
	}
	if got := str(w, "shared_with_upstream"); got != "ONCE" {
		t.Errorf("%s shared_with_upstream = %q, want ONCE", extproc.ClientCertFilterStateKey, got)
	}
	if got := str(child(child(w, "format_string"), "text_format_source"), "inline_string"); got != extproc.EgressClientCertFormat {
		t.Errorf("%s is set from %q, want %q", extproc.ClientCertFilterStateKey, got, extproc.EgressClientCertFormat)
	}

	chain := byName(list(mitmListener(t, tree), "filter_chains"), extproc.EgressTLSMITMFilterChainName)
	_, extProcAt, filters := extProcOf(chain)
	at := -1
	for i, f := range filters {
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			if str(v, "object_key") == extproc.ClientCertFilterStateKey {
				at = i
			}
		}
	}
	if at < extProcAt {
		t.Errorf("chain %q sets %s at http_filters[%d], want it after ext_proc at [%d]", extproc.EgressTLSMITMFilterChainName, extproc.ClientCertFilterStateKey, at, extProcAt)
	}

	all := clusters(tree)
	for _, vh := range list(child(hcm(chain), "route_config"), "virtual_hosts") {
		for _, r := range list(vh, "routes") {
			name := str(child(r, "route"), "cluster")
			cluster := byName(all, name)
			tree := child(child(cluster, "transport_socket_matcher"), "matcher_tree")
			if got := str(child(child(tree, "input"), "typed_config"), "key"); got != extproc.ClientCertFilterStateKey {
				t.Errorf("cluster %q picks its transport socket on %q, want %s", name, got, extproc.ClientCertFilterStateKey)
				continue
			}
			match := child(child(child(tree, "prefix_match_map"), "map"), extproc.ClientCertNamePrefix)
			socketName := str(child(child(match, "action"), "typed_config"), "name")
			socket := child(child(byName(list(cluster, "transport_socket_matches"), socketName), "transport_socket"), "typed_config")
			if socket == nil {
				t.Errorf("cluster %q has no transport socket for names starting with %q", name, extproc.ClientCertNamePrefix)
				continue
			}
			if keys, ok := socket["max_session_keys"].(float64); !ok || keys != 0 {
				t.Errorf("cluster %q's client certificate socket resumes TLS sessions; a resumed session skips the client certificate", name)
			}
			if got := str(child(child(socket, "common_tls_context"), "tls_params"), "tls_maximum_protocol_version"); got != "TLSv1_3" {
				t.Errorf("cluster %q's client certificate socket allows TLS up to %q, want TLSv1_3 so the certificate is sent encrypted", name, got)
			}
			selector := child(child(child(socket, "common_tls_context"), "custom_tls_certificate_selector"), "typed_config")
			if got := str(child(child(selector, "certificate_mapper"), "typed_config"), "@type"); !strings.HasSuffix(got, "filter_state_override.v3.Config") {
				t.Errorf("cluster %q's client certificate socket maps the secret name with %q, want filter_state_override", name, got)
			}
			for _, svc := range list(child(child(selector, "config_source"), "api_config_source"), "grpc_services") {
				if sds := str(child(svc, "envoy_grpc"), "cluster_name"); byName(all, sds) == nil {
					t.Errorf("cluster %q fetches client certificates from cluster %q, which does not exist", name, sds)
				}
			}
		}
	}
}

func mustJSON(t *testing.T, n node) string {
	t.Helper()
	b, err := yaml.Marshal(n)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	j, err := yaml.YAMLToJSON(b)
	if err != nil {
		t.Fatalf("to json: %v", err)
	}
	return string(j)
}

// mitmListener returns the egress manifest's inner listener.
func mitmListener(t *testing.T, tree node) node {
	t.Helper()
	l := byName(listeners(tree), "mitm_listener")
	if l == nil {
		t.Fatal("no mitm_listener in the egress manifest")
	}
	return l
}

// The matcher must select on the module's verdict and map every verdict, with
// "denied" mapping to no chain. The module runs after both inspectors, and no
// chain keeps a filter_chain_match, which Envoy ignores once a matcher is set.
func TestEgressManifestsInnerListenerSelectsOnTheModuleVerdict(t *testing.T) {
	tree := bootstrapTree(t)
	l := mitmListener(t, tree)

	filters := list(l, "listener_filters")
	module := filterIndex(filters, "envoy.filters.listener.dynamic_modules")
	if module < 0 {
		t.Fatal("mitm_listener has no dynamic_modules listener filter; nothing would write the verdict")
	}
	for _, inspector := range []string{"envoy.filters.listener.tls_inspector", "envoy.filters.listener.http_inspector"} {
		if i := filterIndex(filters, inspector); i < 0 || i > module {
			t.Errorf("%s is at listener_filters[%d], the egress-policy module at [%d]; the module would see no transport protocol or SNI", inspector, i, module)
		}
	}

	matcherTree := child(child(l, "filter_chain_matcher"), "matcher_tree")
	if got := str(child(child(matcherTree, "input"), "typed_config"), "key"); got != extproc.EgressFilterChainFilterStateKey {
		t.Errorf("filter_chain_matcher keys on filter state %q, want %q", got, extproc.EgressFilterChainFilterStateKey)
	}
	actions := child(child(matcherTree, "exact_match_map"), "map")

	chains := map[string]bool{}
	for _, c := range list(l, "filter_chains") {
		chains[str(c, "name")] = true
		if child(c, "filter_chain_match") != nil {
			t.Errorf("chain %q has a filter_chain_match, which Envoy ignores when the listener has a filter_chain_matcher", str(c, "name"))
		}
	}
	for verdict, want := range map[string]string{
		extproc.EgressFilterChainMITM:        extproc.EgressTLSMITMFilterChainName,
		extproc.EgressFilterChainCleartext:   extproc.EgressCleartextFilterChainName,
		extproc.EgressFilterChainPassthrough: "egress_passthrough",
	} {
		got := str(child(child(child(actions, verdict), "action"), "typed_config"), "value")
		if got != want {
			t.Errorf("verdict %q selects chain %q, want %q", verdict, got, want)
		}
		if !chains[got] {
			t.Errorf("verdict %q selects chain %q, which the listener does not have; the connection would be closed", verdict, got)
		}
	}
	if action := child(child(actions, extproc.EgressFilterChainDenied), "action"); action != nil {
		if got := str(child(action, "typed_config"), "value"); chains[got] {
			t.Errorf("verdict %q selects chain %q; a denied connection must match no chain", extproc.EgressFilterChainDenied, got)
		}
	}
}

// The outer ext_proc must accept dev.ate.policy.egress, and the outer chain
// must copy the policy's hash after ext_proc into filter state shared with the
// inner listener, where the module looks the policy up by it.
func TestEgressManifestsConnectLegHandsThePolicyHashToTheInnerListener(t *testing.T) {
	tree := bootstrapTree(t)
	outer := outerChain(t, tree)
	cfg, extProcAt, filters := extProcOf(outer)
	if cfg == nil {
		t.Fatalf("chain %q has no ext_proc filter", extproc.EgressFilterChainName)
	}
	admitted := strs(child(child(cfg, "metadata_options"), "receiving_namespaces"), "untyped")
	if !slices.Contains(admitted, extproc.EgressPolicyMetadataNamespace) {
		t.Errorf("the CONNECT leg's ext_proc does not admit dynamic metadata in %q; the egress rules would be dropped and every ClientHello denied", extproc.EgressPolicyMetadataNamespace)
	}

	storeAt := -1
	for i, f := range filters {
		if str(f, "name") == "envoy.filters.http.dynamic_modules" &&
			str(child(f, "typed_config"), "filter_name") == "envoy_substrate_egress_policy_store" {
			storeAt = i
			break
		}
	}
	if storeAt < 0 {
		t.Fatalf("outer chain %q has no envoy_substrate_egress_policy_store filter", extproc.EgressFilterChainName)
	}
	if storeAt <= extProcAt {
		t.Errorf("outer chain %q runs envoy_substrate_egress_policy_store at [%d], want after ext_proc at [%d]", extproc.EgressFilterChainName, storeAt, extProcAt)
	}

	writers := filterStateWriters(tree, extproc.EgressPolicyHashFilterStateKey)
	if len(writers) != 1 {
		t.Fatalf("%s is set by %d filters, want exactly the CONNECT leg's copy of its answer", extproc.EgressPolicyHashFilterStateKey, len(writers))
	}
	entry := writers[0]
	var gotKeys []string
	var sharedTransitivelyKeys []string
	actionsByKey := map[string]node{}
	at := -1
	for i, f := range filters {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			key := str(v, "object_key")
			gotKeys = append(gotKeys, key)
			actionsByKey[key] = v
			if key == extproc.EgressPolicyHashFilterStateKey {
				at = i
			}
			got := str(v, "shared_with_upstream")
			if key == extproc.UpstreamDynamicHostFilterStateKey {
				// Kept off mitm_listener so passthrough still dials the SNI.
				if got != "" && got != "NONE" {
					t.Errorf("%s has shared_with_upstream %q, want it kept off the inner listener", key, got)
				}
				continue
			}
			if got == "TRANSITIVE" {
				sharedTransitivelyKeys = append(sharedTransitivelyKeys, key)
			} else if got != "ONCE" {
				t.Errorf("%s has shared_with_upstream %q, want ONCE or TRANSITIVE", key, got)
			}
		}
	}
	// Verify that expected state is shared with the upstream.
	wantKeys := []string{
		extproc.ActorIdentityFilterStateKey,
		extproc.ConnectAuthorityFilterStateKey,
		extproc.UpstreamDynamicPortFilterStateKey,
		extproc.ActorUIDFilterStateKey,
		extproc.EgressPolicyHashFilterStateKey,
		extproc.UpstreamDynamicHostFilterStateKey,
	}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("outer chain set_filter_state actions write keys %v, want %v", gotKeys, wantKeys)
	}
	// These keys allow origin pools to be partitioned per actor:port combination.
	wantSharedTransitivelyKeys := []string{
		extproc.ActorIdentityFilterStateKey,
		extproc.ConnectAuthorityFilterStateKey,
	}
	if !slices.Equal(sharedTransitivelyKeys, wantSharedTransitivelyKeys) {
		t.Errorf("outer chain set_filter_state TRANSITIVE keys %v, want %v", sharedTransitivelyKeys, wantSharedTransitivelyKeys)
	}
	// These keys determine pool selection and their values are bound to the pool at the
	// time of pool creation. All CONNECT tunnels that have the same values for these filter
	// state keys share a pool.
	for _, key := range []string{
		extproc.ActorIdentityFilterStateKey,
		extproc.ConnectAuthorityFilterStateKey,
		extproc.ActorUIDFilterStateKey,
		extproc.EgressPolicyHashFilterStateKey,
	} {
		// Make sure factory creates hashable filter state objects, so it impacts pool selection.
		if got := str(actionsByKey[key], "factory_key"); got != "envoy.hashable_string" {
			t.Errorf("%s uses factory %q, want envoy.hashable_string", key, got)
		}
	}
	if at < 0 {
		t.Fatalf("the writer of %s is not on the outer chain, where the answer is", extproc.EgressPolicyHashFilterStateKey)
	}
	if at <= storeAt {
		t.Errorf("%s is set at http_filters[%d], before envoy_substrate_egress_policy_store at [%d]; the not_shared hash filter state does not exist yet", extproc.EgressPolicyHashFilterStateKey, at, storeAt)
	}
	format := child(entry, "format_string")
	if got := str(child(format, "text_format_source"), "inline_string"); got != extproc.EgressPolicyHashFormat {
		t.Errorf("%s is set from %q, want %q", extproc.EgressPolicyHashFilterStateKey, got, extproc.EgressPolicyHashFormat)
	}
	if skip, _ := entry["skip_if_empty"].(bool); !skip {
		t.Errorf("%s is not skip_if_empty; an absent hash would be written as an empty one", extproc.EgressPolicyHashFilterStateKey)
	}
}

// The CONNECT leg copies the actor UID it answers into filter state for the
// inner legs, after ext_proc. The test above checks it is hashable: a tunnel
// sharing a pool with an actor of the same name and another UID would carry
// that actor's UID.
func TestEgressManifestsConnectLegHandsTheActorUIDToTheInnerLegs(t *testing.T) {
	tree := bootstrapTree(t)
	writers := filterStateWriters(tree, extproc.ActorUIDFilterStateKey)
	if len(writers) != 1 {
		t.Fatalf("%s is set by %d filters, want exactly the CONNECT leg's copy of its answer", extproc.ActorUIDFilterStateKey, len(writers))
	}
	entry := writers[0]
	_, extProcAt, filters := extProcOf(outerChain(t, tree))
	at := -1
	for i, f := range filters {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			if str(v, "object_key") == extproc.ActorUIDFilterStateKey {
				at = i
			}
		}
	}
	if at < 0 {
		t.Fatalf("the writer of %s is not on the outer chain, where the answer is", extproc.ActorUIDFilterStateKey)
	}
	if at < extProcAt {
		t.Errorf("%s is set at http_filters[%d], before ext_proc at [%d]; the metadata it reads does not exist yet", extproc.ActorUIDFilterStateKey, at, extProcAt)
	}
	if got := str(child(child(entry, "format_string"), "text_format_source"), "inline_string"); got != extproc.EgressActorUIDFormat {
		t.Errorf("%s is set from %q, want %q", extproc.ActorUIDFilterStateKey, got, extproc.EgressActorUIDFormat)
	}
	if skip, _ := entry["skip_if_empty"].(bool); !skip {
		t.Errorf("%s is not skip_if_empty; an absent UID would be written as an empty one", extproc.ActorUIDFilterStateKey)
	}
	if omit, _ := child(entry, "format_string")["omit_empty_values"].(bool); !omit {
		t.Errorf("%s does not omit empty values; an absent UID would be written as \"-\"", extproc.ActorUIDFilterStateKey)
	}
}

// Denied connections match no chain, so the listener access log is their only
// record. It must log only NR connections and include the SNI, actor, and
// verdict.
func TestEgressManifestsInnerListenerLogsDeniedConnections(t *testing.T) {
	tree := bootstrapTree(t)
	logs := list(mitmListener(t, tree), "access_log")
	if len(logs) == 0 {
		t.Fatal("mitm_listener has no access_log; a ClientHello the module denies would leave no record")
	}
	for i, al := range logs {
		if flags := strs(child(child(al, "filter"), "response_flag_filter"), "flags"); !slices.Contains(flags, "NR") {
			t.Errorf("access_log[%d] is not confined to response flag NR (got %v); it would log every connection the chains already log", i, flags)
		}
		format := child(child(child(al, "typed_config"), "log_format"), "json_format")
		for _, want := range []string{
			"%REQUESTED_SERVER_NAME%",
			"%FILTER_STATE(" + extproc.ActorIdentityFilterStateKey + ":PLAIN)%",
			"%FILTER_STATE(" + extproc.EgressFilterChainFilterStateKey + ":PLAIN)%",
		} {
			found := false
			for _, v := range format {
				if s, ok := v.(string); ok && strings.Contains(s, want) {
					found = true
				}
			}
			if !found {
				t.Errorf("access_log[%d] does not log %s", i, want)
			}
		}
	}
}

// The sdsmint passthrough chain relays TLS unread to the resolved SNI on the
// port the actor dialed: sni_dynamic_forward_proxy resolves the name and
// tcp_proxy dials it through a raw forward-proxy cluster. The address the
// actor dialed must have no way in, and only this chain may dial the raw
// cluster, since nothing else authorizes a by-name dial without a request leg.
func TestEgressManifestsPassthroughChainDialsTheResolvedSNI(t *testing.T) {
	tree := bootstrapTree(t)
	chain := byName(list(mitmListener(t, tree), "filter_chains"), "egress_passthrough")
	if chain == nil {
		t.Fatal("no egress_passthrough chain on mitm_listener")
	}
	filters := list(chain, "filters")
	if len(filters) != 2 || str(filters[0], "name") != "envoy.filters.network.sni_dynamic_forward_proxy" || str(filters[1], "name") != "envoy.filters.network.tcp_proxy" {
		names := make([]string, len(filters))
		for i, f := range filters {
			names[i] = str(f, "name")
		}
		t.Fatalf("egress_passthrough filters = %v, want sni_dynamic_forward_proxy then tcp_proxy", names)
	}
	sni := child(filters[0], "typed_config")
	proxy := child(filters[1], "typed_config")
	if got := str(proxy, "cluster"); got != passthroughForwardProxyCluster {
		t.Errorf("egress_passthrough tcp_proxy dials %q, want %q", got, passthroughForwardProxyCluster)
	}
	if proxy["tunneling_config"] != nil {
		t.Error("egress_passthrough wraps the connection in a CONNECT; it relays bytes as they are")
	}

	cluster := byName(clusters(tree), passthroughForwardProxyCluster)
	if cluster == nil {
		t.Fatalf("no %s cluster", passthroughForwardProxyCluster)
	}
	clusterType := child(child(cluster, "cluster_type"), "typed_config")
	if !strings.Contains(str(clusterType, "@type"), "dynamic_forward_proxy") {
		t.Errorf("%s is not a dynamic forward proxy: %v", passthroughForwardProxyCluster, clusterType["@type"])
	}
	// Envoy rejects two differing configs of one DNS cache, so compare them whole.
	if want, got := mustJSON(t, child(sni, "dns_cache_config")), mustJSON(t, child(clusterType, "dns_cache_config")); want != got || want == "null" {
		t.Errorf("sni_dynamic_forward_proxy dns_cache_config %s differs from the cluster's %s", want, got)
	}
	if cluster["transport_socket"] != nil {
		t.Errorf("%s has a transport socket; the payload is the actor's own TLS and must not be wrapped", passthroughForwardProxyCluster)
	}
	if cluster["typed_extension_protocol_options"] != nil {
		t.Errorf("%s has HTTP protocol options; nothing on the passthrough chain is HTTP", passthroughForwardProxyCluster)
	}

	// Only the passthrough chain may dial the raw forward proxy. The one other
	// raw one is the tcp route's, which has its own test.
	for _, lc := range allChains(tree) {
		if str(lc.chain, "name") == "egress_passthrough" {
			continue
		}
		if strings.Contains(mustJSON(t, lc.chain), passthroughForwardProxyCluster) {
			t.Errorf("chain %q references %s; only egress_passthrough may dial by name without a request leg", str(lc.chain, "name"), passthroughForwardProxyCluster)
		}
	}
	for _, c := range clusters(tree) {
		if name := str(c, "name"); name != passthroughForwardProxyCluster && name != tcpForwardProxyCluster && strings.Contains(mustJSON(t, c), "dynamic_forward_proxy") && !strings.Contains(mustJSON(t, c), `"typed_extension_protocol_options"`) {
			t.Errorf("cluster %q is a dynamic forward proxy without HTTP protocol options; a raw by-name dial has no leg to authorize it", name)
		}
	}

	// Nothing may dial the address the actor chose.
	for _, c := range clusters(tree) {
		if str(c, "type") == "ORIGINAL_DST" {
			t.Errorf("cluster %q is ORIGINAL_DST; the gateway dials only names it resolved, never the actor's address", str(c, "name"))
		}
	}
	if writers := filterStateWriters(tree, extproc.OriginalDstFilterStateKey); len(writers) != 0 {
		t.Errorf("%s is written by %d filters; the gateway must not carry the address the actor dialed to the inner listener", extproc.OriginalDstFilterStateKey, len(writers))
	}
}

// The dialed port reaches the passthrough chain as filter state the outer
// chain copies from the CONNECT leg's answer, after ext_proc and from nothing
// else. The forward proxy falls back to its configured port when the state is
// absent, so a missing port would silently redirect the connection.
func TestEgressManifestsConnectLegHandsTheDialedPortToTheInnerListener(t *testing.T) {
	tree := bootstrapTree(t)
	writers := filterStateWriters(tree, extproc.UpstreamDynamicPortFilterStateKey)
	if len(writers) != 1 {
		t.Fatalf("%s is set by %d filters, want exactly the CONNECT leg's copy of its answer", extproc.UpstreamDynamicPortFilterStateKey, len(writers))
	}
	entry := writers[0]
	_, extProcAt, filters := extProcOf(outerChain(t, tree))
	at := -1
	for i, f := range filters {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			if str(v, "object_key") == extproc.UpstreamDynamicPortFilterStateKey {
				at = i
			}
		}
	}
	if at < 0 {
		t.Fatalf("the writer of %s is not on the outer chain, where the answer is", extproc.UpstreamDynamicPortFilterStateKey)
	}
	if at < extProcAt {
		t.Errorf("%s is set at http_filters[%d], before ext_proc at [%d]; the metadata it reads does not exist yet", extproc.UpstreamDynamicPortFilterStateKey, at, extProcAt)
	}
	if got := str(child(child(entry, "format_string"), "text_format_source"), "inline_string"); got != extproc.EgressDialedPortFormat {
		t.Errorf("%s is set from %q, want %q", extproc.UpstreamDynamicPortFilterStateKey, got, extproc.EgressDialedPortFormat)
	}
	if got := str(entry, "factory_key"); got != "" {
		t.Errorf("%s names factory %q; the factory of the same name is what parses the port", extproc.UpstreamDynamicPortFilterStateKey, got)
	}
	if str(entry, "shared_with_upstream") == "" {
		t.Errorf("%s is not shared with upstream; the passthrough chain would dial its fallback port", extproc.UpstreamDynamicPortFilterStateKey)
	}
}

func TestEgressManifestsMITMLegSkipsExtProcOnFilterState(t *testing.T) {
	tree := bootstrapTree(t)
	chain := byName(list(mitmListener(t, tree), "filter_chains"), extproc.EgressTLSMITMFilterChainName)
	if chain == nil {
		t.Fatalf("no %q chain on mitm_listener", extproc.EgressTLSMITMFilterChainName)
	}
	filters := list(hcm(chain), "http_filters")
	pepAt := filterIndex(filters, "envoy.filters.http.dynamic_modules")
	compAt := filterIndex(filters, compositeFilter)
	if compAt < 0 {
		t.Fatalf("chain %q has no %s filter", extproc.EgressTLSMITMFilterChainName, compositeFilter)
	}
	if pepAt < 0 || pepAt > compAt {
		t.Errorf("chain %q runs %s at [%d] and dynamic_modules at [%d]; the PEP module must run before composite evaluates filter state", extproc.EgressTLSMITMFilterChainName, compositeFilter, compAt, pepAt)
	}
	if got := str(child(filters[pepAt], "typed_config"), "filter_name"); got != "envoy_substrate_egress_pep" {
		t.Errorf("chain %q first dynamic_modules filter_name = %q, want envoy_substrate_egress_pep", extproc.EgressTLSMITMFilterChainName, got)
	}
	matchers := list(child(child(child(filters[compAt], "typed_config"), "matcher"), "matcher_list"), "matchers")
	if len(matchers) != 1 {
		t.Fatalf("chain %q composite filter has %d matchers, want 1", extproc.EgressTLSMITMFilterChainName, len(matchers))
	}
	single := child(child(child(matchers[0], "predicate"), "not_matcher"), "single_predicate")
	if got := str(child(child(single, "input"), "typed_config"), "key"); got != "dev.ate.policy.egress.skip_callout" {
		t.Errorf("chain %q composite matcher keys on filter state %q, want %q", extproc.EgressTLSMITMFilterChainName, got, "dev.ate.policy.egress.skip_callout")
	}
	if got := str(child(single, "value_match"), "exact"); got != "true" {
		t.Errorf("chain %q composite matcher value_match.exact = %q, want %q", extproc.EgressTLSMITMFilterChainName, got, "true")
	}
	inner := child(child(child(child(matchers[0], "on_match"), "action"), "typed_config"), "typed_config")
	if got := str(inner, "name"); got != extProcFilter {
		t.Errorf("chain %q composite action filter = %q, want %q", extproc.EgressTLSMITMFilterChainName, got, extProcFilter)
	}
}

func TestEgressManifestsMITMLegRefreshesEgressPolicy(t *testing.T) {
	tree := bootstrapTree(t)
	chain := byName(list(mitmListener(t, tree), "filter_chains"), extproc.EgressTLSMITMFilterChainName)
	if chain == nil {
		t.Fatalf("no %q chain on mitm_listener", extproc.EgressTLSMITMFilterChainName)
	}
	cfg, extProcAt, filters := extProcOf(chain)
	if cfg == nil {
		t.Fatalf("chain %q has no ext_proc filter", extproc.EgressTLSMITMFilterChainName)
	}
	admitted := strs(child(child(cfg, "metadata_options"), "receiving_namespaces"), "untyped")
	if !slices.Contains(admitted, extproc.EgressPolicyMetadataNamespace) {
		t.Errorf("chain %q ext_proc does not admit dynamic metadata in %q", extproc.EgressTLSMITMFilterChainName, extproc.EgressPolicyMetadataNamespace)
	}
	storeAt := -1
	for i, f := range filters {
		if str(f, "name") != compositeFilter {
			continue
		}
		matchers := list(child(child(child(f, "typed_config"), "matcher"), "matcher_list"), "matchers")
		for _, m := range matchers {
			inner := child(child(child(child(m, "on_match"), "action"), "typed_config"), "typed_config")
			if str(inner, "name") == "envoy.filters.http.dynamic_modules" &&
				str(child(inner, "typed_config"), "filter_name") == "envoy_substrate_egress_policy_store" {
				if len(matchers) != 1 {
					t.Fatalf("chain %q policy_store composite filter has %d matchers, want 1", extproc.EgressTLSMITMFilterChainName, len(matchers))
				}
				single := child(child(child(m, "predicate"), "not_matcher"), "single_predicate")
				if got := str(child(child(single, "input"), "typed_config"), "key"); got != "dev.ate.policy.egress.skip_callout" {
					t.Errorf("chain %q policy_store composite matcher keys on filter state %q, want %q", extproc.EgressTLSMITMFilterChainName, got, "dev.ate.policy.egress.skip_callout")
				}
				if got := str(child(single, "value_match"), "exact"); got != "true" {
					t.Errorf("chain %q policy_store composite matcher value_match.exact = %q, want %q", extproc.EgressTLSMITMFilterChainName, got, "true")
				}
				storeAt = i
			}
		}
	}
	if storeAt <= extProcAt {
		t.Errorf("chain %q runs envoy_substrate_egress_policy_store at [%d], want after ext_proc at [%d]", extproc.EgressTLSMITMFilterChainName, storeAt, extProcAt)
	}
}

// A winning tcp rule relays from the CONNECT chain without sniffing, using the
// answered name and shared DNS cache, and nothing else may dial its cluster.
func TestEgressManifestsConnectLegRelaysTCPRulesByName(t *testing.T) {
	tree := bootstrapTree(t)
	outer := outerChain(t, tree)
	outerHCM := hcm(outer)

	var routes []node
	for _, vh := range list(child(outerHCM, "route_config"), "virtual_hosts") {
		routes = append(routes, list(vh, "routes")...)
	}
	if len(routes) != 2 {
		t.Fatalf("the CONNECT chain has %d routes, want the tcp route and then the default", len(routes))
	}
	tcp, fallback := routes[0], routes[1]
	if got := str(child(tcp, "route"), "cluster"); got != tcpForwardProxyCluster {
		t.Fatalf("the first CONNECT route goes to %q, want %q: the default route would take every tunnel first", got, tcpForwardProxyCluster)
	}
	if child(tcp, "match")["connect_matcher"] == nil {
		t.Error("the tcp route does not match CONNECT only")
	}
	if dial := dialMatchOf(child(tcp, "match")); dial != extproc.EgressDialName {
		t.Errorf("the tcp route matches dial=%q, want %q; a CONNECT no tcp rule allowed would be relayed raw", dial, extproc.EgressDialName)
	}
	if !requiresDialHost(child(tcp, "match")) {
		t.Errorf("the tcp route does not require %s:%s; without the answered name the forward proxy would dial the CONNECT authority as sent", extproc.EgressMetadataNamespace, extproc.EgressDialHostKey)
	}
	if got := str(child(tcp, "route"), "timeout"); got != "0s" {
		t.Errorf("the tcp route has timeout %q, want 0s; a long-lived connection would be cut", got)
	}
	if got := str(child(tcp, "route"), "idle_timeout"); got != "3600s" {
		t.Errorf("the tcp route has idle_timeout %q, want 3600s so idle DB pools and SSH sessions are not cut at 5m", got)
	}
	upgrades := list(child(tcp, "route"), "upgrade_configs")
	if len(upgrades) != 1 || str(upgrades[0], "upgrade_type") != "CONNECT" || upgrades[0]["connect_config"] == nil {
		t.Error("the tcp route does not terminate the CONNECT; the origin would receive the CONNECT request itself")
	}
	if got := str(child(fallback, "route"), "cluster"); got != "mitm_internal" {
		t.Errorf("the default CONNECT route goes to %q, want mitm_internal", got)
	}
	if len(list(child(fallback, "match"), "dynamic_metadata")) != 0 {
		t.Error("the default CONNECT route matches on dynamic metadata; a tunnel without that answer would have no route")
	}

	cfg, extProcAt, filters := extProcOf(outer)
	if cfg == nil {
		t.Fatalf("chain %q has no ext_proc filter", extproc.EgressFilterChainName)
	}
	if admitted := strs(child(child(cfg, "metadata_options"), "receiving_namespaces"), "untyped"); !slices.Contains(admitted, extproc.EgressMetadataNamespace) {
		t.Errorf("the CONNECT leg's ext_proc does not admit dynamic metadata in %q; the tcp route would never match", extproc.EgressMetadataNamespace)
	}
	forwardProxyAt := filterIndex(filters, forwardProxyFilter)
	if forwardProxyAt < 0 {
		t.Fatalf("the CONNECT chain has no %s filter; the tcp route's cluster would have no resolved host to dial", forwardProxyFilter)
	}
	forwardProxy := child(filters[forwardProxyAt], "typed_config")
	if allow, _ := forwardProxy["allow_dynamic_host_from_filter_state"].(bool); !allow {
		t.Errorf("the CONNECT chain's %s resolves the CONNECT authority as sent, not %s", forwardProxyFilter, extproc.UpstreamDynamicHostFilterStateKey)
	}
	var entry node
	at := -1
	for i, f := range filters {
		if str(f, "name") != setFilterStateFilter {
			continue
		}
		for _, v := range list(child(f, "typed_config"), "on_request_headers") {
			if str(v, "object_key") == extproc.UpstreamDynamicHostFilterStateKey {
				entry, at = v, i
			}
		}
	}
	if at < 0 {
		t.Fatalf("the CONNECT chain does not set %s", extproc.UpstreamDynamicHostFilterStateKey)
	}
	if at < extProcAt || at > forwardProxyAt {
		t.Errorf("the CONNECT chain sets %s at http_filters[%d], want it between ext_proc at [%d] and %s at [%d]", extproc.UpstreamDynamicHostFilterStateKey, at, extProcAt, forwardProxyFilter, forwardProxyAt)
	}
	if got := str(child(child(entry, "format_string"), "text_format_source"), "inline_string"); got != extproc.EgressDialHostFormat {
		t.Errorf("the CONNECT chain sets %s from %q, want %q", extproc.UpstreamDynamicHostFilterStateKey, got, extproc.EgressDialHostFormat)
	}
	if skip, _ := entry["skip_if_empty"].(bool); !skip {
		t.Errorf("%s is not skip_if_empty; a tunnel no tcp rule allowed would get an empty name to dial", extproc.UpstreamDynamicHostFilterStateKey)
	}
	if omit, _ := child(entry, "format_string")["omit_empty_values"].(bool); !omit {
		t.Errorf("%s does not omit empty values; an absent host would be written as \"-\"", extproc.UpstreamDynamicHostFilterStateKey)
	}

	all := clusters(tree)
	cluster := byName(all, tcpForwardProxyCluster)
	if cluster == nil {
		t.Fatalf("no %s cluster", tcpForwardProxyCluster)
	}
	if got := str(child(cluster, "cluster_type"), "name"); got != dfpClusterType {
		t.Errorf("%s is of type %q, want a dynamic forward proxy", tcpForwardProxyCluster, got)
	}
	// Envoy rejects differing configs of one DNS cache, and the shared one
	// carries the address filter.
	clusterCache := child(child(child(cluster, "cluster_type"), "typed_config"), "dns_cache_config")
	if want, got := mustJSON(t, child(forwardProxy, "dns_cache_config")), mustJSON(t, clusterCache); want != got || want == "null" {
		t.Errorf("the CONNECT chain's forward proxy dns_cache_config %s differs from the cluster's %s", want, got)
	}
	if got := str(clusterCache, "dns_lookup_family"); got != "ALL" {
		t.Errorf("%s dns_lookup_family = %q, want ALL for IPv4 and IPv6 upstreams", tcpForwardProxyCluster, got)
	}
	if len(list(child(clusterCache, "resolved_address_filter"), "ranges")) == 0 {
		t.Errorf("%s resolves without the address filter; a name could lead to loopback or a metadata server", tcpForwardProxyCluster)
	}
	if cluster["transport_socket"] != nil {
		t.Errorf("%s has a transport socket; the bytes are the actor's own and must not be wrapped", tcpForwardProxyCluster)
	}
	if cluster["typed_extension_protocol_options"] != nil {
		t.Errorf("%s has HTTP protocol options; the relayed bytes are not HTTP", tcpForwardProxyCluster)
	}
	base := byName(all, "egress_forward_proxy")
	if want, got := mustJSON(t, child(base, "circuit_breakers")), mustJSON(t, child(cluster, "circuit_breakers")); want != got || want == "null" {
		t.Errorf("%s circuit_breakers = %s, want egress_forward_proxy's %s", tcpForwardProxyCluster, got, want)
	}
	for _, lc := range allChains(tree) {
		if str(lc.chain, "name") == extproc.EgressFilterChainName {
			continue
		}
		if strings.Contains(mustJSON(t, lc.chain), tcpForwardProxyCluster) {
			t.Errorf("chain %q references %s; only the CONNECT chain's tcp route may dial it", str(lc.chain, "name"), tcpForwardProxyCluster)
		}
	}

	logJSON := mustJSON(t, outerHCM)
	for _, field := range []string{"cluster=%UPSTREAM_CLUSTER%", "upstream=%UPSTREAM_HOST%"} {
		if !strings.Contains(logJSON, field) {
			t.Errorf("the CONNECT chain's access log does not include %s", field)
		}
	}
}
