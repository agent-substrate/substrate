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
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

// fakeAddresses is the range DNS correlation answers from.
var fakeAddresses = netip.MustParsePrefix("198.18.0.0/15")

// TestActorDNSCorrelation: with DNS correlation, an actor's lookup of a name
// matched by a tcp rule returns a fake address, and its connection to that
// address reaches the egress gateway as a CONNECT to the name. A winning tcp
// rule relays a server-first plain TCP protocol end to end, while a direct IP
// connection never matches a tcp rule. After a suspend and resume, kept fake
// addresses still lead to their names for both HTTP and plain TCP.
//
// DNS correlation is a preview feature: install the cluster with its gate and
// pass the gate to the suite, which skips the test otherwise.
//
//	ATE_PREVIEW=EgressTCPHostnameRules go run ./cmd/ate-setup --kind deploy ate-system --credential-provider='{"name":"k8s.io"}'
//	hack/run-e2e-kind.sh ./internal/e2e/suites/networking -run TestActorDNSCorrelation -v -args --no-color --preview=EgressTCPHostnameRules
func TestActorDNSCorrelation(t *testing.T) {
	e2e.RequirePreview(t, preview.GateEgressTCPHostnameRules)
	if e2e.IsAgentGateway() {
		t.Skip("the test reads fields only Envoy's CONNECT access log has")
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	origin := egressHTTPTarget()
	target := e2e.DeployServerPod(t, ctx, origin)
	name := fmt.Sprintf("%s.%s.svc.cluster.local", origin.Name, target.Namespace)
	// Server-first plain TCP origin: speaks before the client does, so it only
	// works when the gateway relays without HTTP/TLS sniffing.
	tcpOrigin := e2e.ServerPod{
		Name:       "egresstcp",
		ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args:       []string{"tcp"},
		Port:       9000,
		Namespace:  target.Namespace,
		TCPProbe:   true,
	}
	tcpTarget := e2e.DeployServerPod(t, ctx, tcpOrigin)
	tcpName := fmt.Sprintf("%s.%s.svc.cluster.local", tcpOrigin.Name, tcpTarget.Namespace)
	// A distinct cluster name with only an http rule, so search-list expansion
	// cannot match the tcp rules.
	const httpOnlyName = "kubernetes.default.svc.cluster.local"
	originURL := "http://" + name + "/healthz"
	authority := net.JoinHostPort(name, "80")
	tcpAuthority := net.JoinHostPort(tcpName, "9000")

	atespace, _ := e2e.DeployProbe(t, "dnscorrelation")
	const id = "correlated"
	ref := &ateapi.ObjectRef{Atespace: atespace, Name: id}
	actorRef := resources.ActorRef{Atespace: atespace, Name: id}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: e2e.ProbeName},
	}}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: ref})
		_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: ref})
	})
	// Before the resume, so the actor's first lookup already finds the policy.
	// name has tcp on port 22 to trigger a fake address while http on port 80
	// still decides HTTP fetches; tcpName has tcp on port 9000 for raw relay.
	e2e.EnsureEgressPolicy(t, ctx, clients, ref,
		e2e.EgressAllowHTTP(name, httpOnlyName),
		e2e.EgressAllowTCP([]int32{22}, name),
		e2e.EgressAllowTCP([]int32{9000}, tcpName),
	)
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	router := mustRouterClient(t, ctx)
	defer router.Close()

	// Old enough to hold every CONNECT of this test whatever the clock skew
	// between here and the gateway.
	since := metav1.NewTime(time.Now().Add(-time.Minute))
	// Each activation of the actor gets its own certificate, so the serial of
	// the certificate a CONNECT came with tells the two activations apart.
	httpSerials := map[string]bool{}
	tcpSerials := map[string]bool{}
	// expectConnectByName waits for an accepted CONNECT to wantAuthority on
	// wantCluster from an activation of the actor not yet recorded in seen.
	expectConnectByName := func(wantAuthority, wantCluster string, seen map[string]bool, when string) {
		t.Helper()
		actorSAN := "/worker-for-actor/" + atespace + "/" + id
		waitForAccessLog(t, ctx, since, fmt.Sprintf("an accepted CONNECT to %s (%s) %s", wantAuthority, wantCluster, when), func(lines []gatewayAccessLogLine) bool {
			for _, line := range lines {
				got, _ := accessLogField(line.text, "authority")
				code, _ := accessLogField(line.text, "code")
				san, _ := accessLogField(line.text, "peer_san")
				serial, ok := accessLogField(line.text, "peer_serial")
				cluster, _ := accessLogField(line.text, "cluster")
				upstream, _ := accessLogField(line.text, "upstream")
				if got != wantAuthority || code != "200" || !strings.HasSuffix(san, actorSAN) || !ok || seen[serial] {
					continue
				}
				if wantCluster != "" && cluster != wantCluster {
					continue
				}
				if wantCluster == "egress_forward_proxy_tcp" && (upstream == "" || upstream == "-") {
					continue
				}
				seen[serial] = true
				return true
			}
			return false
		})
	}

	fake := lookupFromProbe(t, ctx, router, actorRef, name)
	if !fakeAddresses.Contains(fake) {
		t.Fatalf("%s resolved to %s inside the actor, want an address in %s", name, fake, fakeAddresses)
	}
	tcpFake := lookupFromProbe(t, ctx, router, actorRef, tcpName)
	if !fakeAddresses.Contains(tcpFake) {
		t.Fatalf("%s resolved to %s inside the actor, want an address in %s", tcpName, tcpFake, fakeAddresses)
	}
	realAddr := lookupFromProbe(t, ctx, router, actorRef, httpOnlyName)
	if fakeAddresses.Contains(realAddr) {
		t.Fatalf("%s resolved to fake address %s without a tcp rule, want its real address", httpOnlyName, realAddr)
	}
	if status := fetchFromProbe(t, ctx, router, actorRef, originURL, ""); status != "200" {
		t.Fatalf("fetch of %s returned status %q, want 200", originURL, status)
	}
	expectConnectByName(authority, "mitm_internal", httpSerials, "for the address the actor looked up")

	if banner, reply := tcpFromProbe(t, ctx, router, actorRef, tcpAuthority, "hello"); banner != "BANNER ready" || reply != "ECHO hello" {
		t.Fatalf("tcp to %s got banner=%q reply=%q, want %q and %q", tcpAuthority, banner, reply, "BANNER ready", "ECHO hello")
	}
	expectConnectByName(tcpAuthority, "egress_forward_proxy_tcp", tcpSerials, "for the tcp rule")

	// A direct IP CONNECT never matches a tcp rule, so it must enter
	// mitm_internal and fail on the server-first origin instead of relaying.
	if out := tcpOnceFromProbe(t, ctx, router, actorRef, tcpTarget.Address(), "hello"); out.Error == "" || out.Banner != "" {
		t.Fatalf("direct IP tcp to %s succeeded unexpectedly: %+v", tcpTarget.Address(), out)
	}
	expectConnectByName(tcpTarget.Address(), "mitm_internal", map[string]bool{}, "for the direct IP connection")

	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	waitForActorState(t, ctx, clients, atespace, id, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor after suspend: %v", err)
	}

	// The actor connects to the addresses it was given before the suspend,
	// without looking either name up again.
	kept := netip.AddrPortFrom(fake, 80).String()
	if status := fetchFromProbe(t, ctx, router, actorRef, originURL, kept); status != "200" {
		t.Fatalf("after a resume, fetch of %s dialed at %s returned status %q, want 200", originURL, kept, status)
	}
	expectConnectByName(authority, "mitm_internal", httpSerials, "for the address the actor kept across a suspend")
	if again := lookupFromProbe(t, ctx, router, actorRef, name); again != fake {
		t.Errorf("after a resume, %s resolved to %s, want %s as before the suspend", name, again, fake)
	}

	keptTCP := netip.AddrPortFrom(tcpFake, 9000).String()
	if banner, reply := tcpFromProbe(t, ctx, router, actorRef, keptTCP, "after-resume"); banner != "BANNER ready" || reply != "ECHO after-resume" {
		t.Fatalf("after a resume, tcp to %s dialed at %s got banner=%q reply=%q, want %q and %q", tcpAuthority, keptTCP, banner, reply, "BANNER ready", "ECHO after-resume")
	}
	expectConnectByName(tcpAuthority, "egress_forward_proxy_tcp", tcpSerials, "for the tcp address kept across a suspend")
	if again := lookupFromProbe(t, ctx, router, actorRef, tcpName); again != tcpFake {
		t.Errorf("after a resume, %s resolved to %s, want %s as before the suspend", tcpName, again, tcpFake)
	}
}

// lookupFromProbe resolves host from inside the probe actor and returns the
// IPv4 address it resolved to.
func lookupFromProbe(t *testing.T, ctx context.Context, router *e2e.RouterClient, actor resources.ActorRef, host string) netip.Addr {
	t.Helper()
	var out struct {
		Addrs []string `json:"addrs"`
		Error string   `json:"error"`
	}
	getFromProbe(t, ctx, router, actor, "/lookup?host="+url.QueryEscape(host), &out)
	if out.Error != "" {
		t.Fatalf("lookup of %s inside the actor failed: %s", host, out.Error)
	}
	for _, raw := range out.Addrs {
		if addr, err := netip.ParseAddr(raw); err == nil && addr.Is4() {
			return addr
		}
	}
	t.Fatalf("lookup of %s inside the actor returned %v, want an IPv4 address", host, out.Addrs)
	return netip.Addr{}
}

// fetchFromProbe has the probe actor fetch origin and returns the origin's
// HTTP status. With dial, the probe connects to that address instead of
// resolving origin's host. A fetch that fails or returns a 5xx is retried for
// a while: the gateway's path to the origin may still be propagating.
func fetchFromProbe(t *testing.T, ctx context.Context, router *e2e.RouterClient, actor resources.ActorRef, origin, dial string) string {
	t.Helper()
	// roots=system: the fetch is plain HTTP, and the fixture projects no
	// trust bundle for the default mode to load.
	path := "/fetch?roots=system&url=" + url.QueryEscape(origin)
	if dial != "" {
		path += "&dial=" + url.QueryEscape(dial)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		var out struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		getFromProbe(t, ctx, router, actor, path, &out)
		if out.Error == "" && len(out.Status) > 0 && out.Status[0] != '5' {
			return out.Status
		}
		if time.Now().After(deadline) {
			t.Fatalf("fetch of %s from the actor kept failing: status %q, error %q", origin, out.Status, out.Error)
		}
		time.Sleep(2 * time.Second)
	}
}

type tcpProbeResult struct {
	Banner string `json:"banner"`
	Reply  string `json:"reply"`
	Error  string `json:"error"`
}

func tcpOnceFromProbe(t *testing.T, ctx context.Context, router *e2e.RouterClient, actor resources.ActorRef, addr, send string) tcpProbeResult {
	t.Helper()
	var out tcpProbeResult
	path := "/tcp?addr=" + url.QueryEscape(addr) + "&send=" + url.QueryEscape(send)
	getFromProbe(t, ctx, router, actor, path, &out)
	return out
}

// tcpFromProbe retries while the actor's policy or the gateway's path to the
// origin propagates, matching fetchFromProbe.
func tcpFromProbe(t *testing.T, ctx context.Context, router *e2e.RouterClient, actor resources.ActorRef, addr, send string) (string, string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		out := tcpOnceFromProbe(t, ctx, router, actor, addr, send)
		if out.Error == "" && out.Banner != "" {
			return out.Banner, out.Reply
		}
		if time.Now().After(deadline) {
			t.Fatalf("tcp exchange to %s from the actor kept failing: %+v", addr, out)
		}
		time.Sleep(2 * time.Second)
	}
}

// getFromProbe GETs path on the probe actor through the router and decodes
// the JSON reply into out, retrying while the actor's route is not up.
func getFromProbe(t *testing.T, ctx context.Context, router *e2e.RouterClient, actor resources.ActorRef, path string, out any) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		resp, err := router.Get(ctx, actor, path)
		if err != nil {
			t.Fatalf("GET %s on the probe actor: %v", path, err)
		}
		if resp.StatusCode == http.StatusOK {
			err := json.NewDecoder(resp.Body).Decode(out)
			resp.Body.Close()
			if err != nil {
				t.Fatalf("decoding the probe's reply to %s: %v", path, err)
			}
			return
		}
		resp.Body.Close()
		if time.Now().After(deadline) {
			t.Fatalf("GET %s on the probe actor returned HTTP %d", path, resp.StatusCode)
		}
		time.Sleep(time.Second)
	}
}
