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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The EgressPolicy half of egress: the other TestActorEgress* tests give their
// actors an allow-everything policy and prove traffic flows; these give theirs
// a narrow one and prove what does not. A request the gateway can read is
// decided per request on its Host, by the http rules in the clear and the
// https rules once decrypted.

// notTransient stops the retry loop on anything but the 503 a request sees
// while the actor's route is still propagating; a denial is a final answer.
func notTransient(status int, _ []byte) bool { return status != http.StatusServiceUnavailable }

// reached stops the retry loop only on success. A lane expecting the fetch to
// work sees more transients than the 503 above (the minted leaf fails
// verification until kubelet has propagated the CA pool), all of them 502s the
// actor cannot tell from a denial.
func reached(status int, _ []byte) bool { return status == http.StatusOK }

// TestActorEgressPolicyDeniesUnlistedHost: the policy names one hostname, so
// the origin is reachable by that name and refused by its address, which is
// the same server.
func TestActorEgressPolicyDeniesUnlistedHost(t *testing.T) {
	ctx := context.Background()
	dataplane := e2e.CurrentAtenetDataplane()
	origin := egressHTTPTarget()
	target := e2e.DeployServerPod(t, ctx, origin)
	allowed := fmt.Sprintf("%s.%s.svc.cluster.local", origin.Name, target.Namespace)

	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, "egress-policy", e2e.EgressFixture(), e2e.EgressAllowHTTP(allowed))
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}

	url := "http://" + allowed + "/healthz"
	status, body := fetchThroughEgressActor(t, ctx, router, actorRef, url)
	if status != http.StatusOK {
		t.Fatalf("fetch of the allowed host %s returned HTTP %d, want 200; body: %s", url, status, body)
	}

	url = fmt.Sprintf("http://%s/healthz", target.Address())
	status, body = fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, notTransient)
	if !dataplane.IsEgressPolicyDenied(status, string(body)) {
		t.Fatalf("fetch of the same origin by address %s returned HTTP %d, want an egress-policy denial; body: %s", url, status, body)
	}
	t.Logf("fetch by address was denied as expected: %s", body)
}

// TestActorEgressRequiresPolicy: an actor with no EgressPolicy is denied.
func TestActorEgressRequiresPolicy(t *testing.T) {
	ctx := context.Background()
	dataplane := e2e.CurrentAtenetDataplane()
	target := e2e.DeployServerPod(t, ctx, egressHTTPTarget())

	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, "egress-nopolicy", e2e.EgressFixture())
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}

	// There is no allowed fetch to prove the route is up, so wait on the
	// demo's readiness endpoint; otherwise a 503 from a route not yet
	// propagated would look like the answer we want.
	waitForActorRoute(t, ctx, router, actorRef)

	url := fmt.Sprintf("http://%s/healthz", target.Address())
	status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, notTransient)
	if !dataplane.IsEgressPolicyDenied(status, string(body)) {
		t.Fatalf("fetch by an actor with no policy returned HTTP %d, want an egress-policy denial; body: %s", status, body)
	}
	t.Logf("egress was denied as expected: %s", body)
}

// TestActorEgressHTTPSByHostname: the policy allows one origin by name for
// interception and another for passthrough, and the gateway handles each the
// way its rule says and refuses a name no rule lists.
//
// Both origins serve service-DNS certificates, which the gateway trusts and
// the actor does not, so the certificate the actor verifies tells the two
// paths apart.
func TestActorEgressHTTPSByHostname(t *testing.T) {
	ctx := context.Background()
	dataplane := e2e.CurrentAtenetDataplane()

	const mitmBody, passthroughBody = "mitm origin", "passthrough origin"
	mitm := e2e.DeployServerPod(t, ctx, egressHTTPSTarget("mitm-origin", mitmBody))
	passthroughSpec := egressHTTPSTarget("passthrough-origin", passthroughBody)
	passthroughSpec.Namespace = mitm.Namespace
	passthrough := e2e.DeployServerPod(t, ctx, passthroughSpec)

	// Include an HTTP rule for the .cluster.local FQDNs so cluster DNS search-path
	// resolution succeeds while port 443 TLS rules still match only SvcName().
	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, "egress-sni", e2e.EgressFixture(),
		e2e.EgressAllowHTTP(mitm.SvcName()+".cluster.local", passthrough.SvcName()+".cluster.local"),
		e2e.EgressAllowHTTPS(mitm.SvcName()),
		e2e.EgressAllowPassthrough(passthrough.SvcName()),
	)
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	t.Run("mitm", func(t *testing.T) {
		// The actor's default roots hold the gateway's CA but not the
		// service-DNS signer, so a verified fetch means the gateway minted the
		// leaf the actor saw.
		url := "https://" + mitm.SvcName() + "/healthz"
		status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, reached)
		if status != http.StatusOK {
			t.Fatalf("fetch of %s returned HTTP %d, want 200; body: %s", url, status, body)
		}
		if got := decodeEgressFetch(t, body); got.Body != mitmBody || !got.TLS {
			t.Errorf("fetch of %s = %+v, want verified TLS and body %q", url, got, mitmBody)
		}
	})

	t.Run("passthrough", func(t *testing.T) {
		// Trusting only the service-DNS signer, the fetch verifies against the
		// origin's own certificate alone, which an intercepting gateway would
		// have replaced with a minted leaf.
		url := "https://" + passthrough.SvcName() + "/healthz"
		payload, err := json.Marshal(map[string]string{"url": url, "rootCA": e2e.ServiceDNSTrustBundle(t, ctx, e2e.GetClients())})
		if err != nil {
			t.Fatalf("marshaling the fetch request for %s: %v", url, err)
		}
		status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/", payload, reached)
		if status != http.StatusOK {
			t.Fatalf("fetch of %s returned HTTP %d, want 200; body: %s", url, status, body)
		}
		if got := decodeEgressFetch(t, body); got.Body != passthroughBody || !got.TLS {
			t.Errorf("fetch of %s = %+v, want verified TLS and body %q", url, got, passthroughBody)
		}
	})

	t.Run("unlisted host denied", func(t *testing.T) {
		// The MITM origin by its fully qualified name, which no rule lists
		// (rules match names exactly) and its certificate does not cover. A
		// gateway that wrongly intercepted it fails upstream with a 503; one
		// that wrongly passed it through hands the actor that certificate.
		url := "https://" + mitm.SvcName() + ".cluster.local/healthz"
		status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, notTransient)
		if !dataplane.IsEgressPolicyDenied(status, string(body)) {
			t.Fatalf("fetch of %s, outside the policy, returned HTTP %d, want an egress-policy denial; body: %s", url, status, body)
		}
		// Denied TLS closes at ClientHello, which the actor reports as
		// the same 502 as any failed fetch; a certificate error in it means the
		// handshake reached the origin.
		if got := decodeEgressFetch(t, body); strings.Contains(got.Error, "x509") || strings.Contains(got.Error, "certificate") {
			t.Fatalf("fetch of %s, outside the policy, failed certificate verification instead of being denied, so the gateway passed it through; body: %s", url, body)
		}
		t.Logf("fetch of %s was denied as expected: %s", url, body)
	})
}

// originPostFetchLog is logged by testserver's POST /fetch handler as soon as
// it receives the request headers, before it reads the request body.
const originPostFetchLog = "testserver http: received POST /fetch"

type egressPostResult struct {
	status int
	body   []byte
	err    error
}

// This test validates that TLS passthrough connection is denied when policy changes
// even if there are outstanding connections that were allowed by the previous policy.
func TestActorEgressPassthroughPolicyRefresh(t *testing.T) {
	ctx := t.Context()
	dataplane := e2e.CurrentAtenetDataplane()
	origin, address, rootCA := prepareProtocolOrigin(t, ctx, e2e.ServerPod{
		Name:       "passthrough-origin",
		ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args:       []string{"http"},
		Port:       80,
		TargetPort: 8080,
		TLSPort:    443,
	}, true)

	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, "egress-passthrough-refresh", e2e.EgressFixture(), e2e.EgressAllowPassthrough("*"))
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	// Confirm the origin Service route and DNS are reachable over passthrough
	// before starting the slow /post request.
	healthURL := "https://" + address + "/healthz"
	healthPayload, err := json.Marshal(map[string]string{"url": healthURL, "rootCA": rootCA})
	if err != nil {
		t.Fatalf("marshaling /healthz request: %v", err)
	}
	if status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/", healthPayload, reached); status != http.StatusOK {
		t.Fatalf("warmup GET %s returned HTTP %d, want 200; body: %s", healthURL, status, body)
	}

	// Ask egress actor to POST to /fetch on the test server. Test server /fetch handler
	// waits for the entire body before responding.
	url := "https://" + address + "/fetch"
	postPayload, err := json.Marshal(map[string]string{"url": url, "rootCA": rootCA})
	if err != nil {
		t.Fatalf("marshaling /post request: %v", err)
	}

	// Keep the goroutine free of testing.T calls and ensure it exits before
	// router.Close runs if the test fails early.
	postCtx, cancelPost := context.WithCancel(ctx)
	firstResult := make(chan egressPostResult, 1)
	go func() {
		status, body, err := postJSONThroughRouter(postCtx, router, actorRef, "/post", postPayload)
		firstResult <- egressPostResult{status: status, body: body, err: err}
	}()
	firstFinished := false
	defer func() {
		cancelPost()
		if !firstFinished {
			<-firstResult
		}
	}()

	// Wait until the origin has accepted TLS and received POST #1's headers
	// before replacing the passthrough policy.
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	early, exitedEarly, err := waitForOriginLog(waitCtx, origin, originPostFetchLog, firstResult)
	if err != nil {
		t.Fatalf("waiting for %s/%s to receive first POST: %v", origin.Namespace, origin.Name, err)
	}
	if exitedEarly {
		firstFinished = true
		if early.err != nil {
			t.Fatalf("first POST to %s failed before origin logged receipt: %v", url, early.err)
		}
		t.Fatalf("first POST to %s completed before origin logged receipt: HTTP %d; body: %s", url, early.status, early.body)
	}

	// Keep DNS authorized so the second connection tests the PEP, not the DNS relay.
	e2e.EnsureEgressPolicy(t, ctx, e2e.GetClients(), actorRef.ToObjectRef(), e2e.EgressAllowHTTP(origin.SvcName()+".cluster.local"))
	// Wait for the policy cached in ext_proc server to expire, so it will fetch the new one.
	// ext_proc cache freshness interval is 10 seconds.
	time.Sleep(11 * time.Second)

	status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/post", postPayload, notTransient)
	if !dataplane.IsEgressPolicyDenied(status, string(body)) {
		t.Fatalf("second POST to %s after policy update returned HTTP %d, want an egress-policy denial; body: %s", url, status, body)
	}

	first := <-firstResult
	firstFinished = true
	if first.err != nil {
		t.Fatalf("first POST to %s failed: %v", url, first.err)
	}
	if first.status != http.StatusOK {
		t.Fatalf("first POST to %s returned HTTP %d, want 200; body: %s", url, first.status, first.body)
	}
}

// waitForOriginLog polls origin's pod logs until target appears or earlyDone
// delivers a result. Transient log-read errors are retried until ctx expires.
func waitForOriginLog(ctx context.Context, origin e2e.Server, target string, earlyDone <-chan egressPostResult) (egressPostResult, bool, error) {
	pods := e2e.GetClients().K8s.CoreV1().Pods(origin.Namespace)
	var lastErr error
	for {
		select {
		case res := <-earlyDone:
			return res, true, nil
		default:
		}
		logs, err := pods.GetLogs(origin.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			lastErr = err
		} else {
			lastErr = nil
			if strings.Contains(string(logs), target) {
				return egressPostResult{}, false, nil
			}
		}
		if ctx.Err() != nil {
			return egressPostResult{}, false, formatOriginLogTimeoutError(target, ctx.Err(), lastErr)
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case res := <-earlyDone:
			timer.Stop()
			return res, true, nil
		case <-ctx.Done():
			timer.Stop()
			return egressPostResult{}, false, formatOriginLogTimeoutError(target, ctx.Err(), lastErr)
		case <-timer.C:
		}
	}
}

func formatOriginLogTimeoutError(target string, ctxErr, lastErr error) error {
	if lastErr == nil {
		return fmt.Errorf("%q did not appear in logs: %w", target, ctxErr)
	}
	if errors.Is(lastErr, ctxErr) {
		return fmt.Errorf("%q did not appear in logs: %w", target, lastErr)
	}
	return fmt.Errorf("%q did not appear in logs (%w; last fetch error: %w)", target, ctxErr, lastErr)
}

func TestActorEgressPendingPlaintextHeadersDoNotBlockMITM(t *testing.T) {
	ctx := t.Context()
	const mitmBody = "mitm origin"
	mitm := e2e.DeployServerPod(t, ctx, egressHTTPSTarget("mitm-origin", mitmBody))
	plaintextSpec := egressHTTPTarget()
	plaintextSpec.Namespace = mitm.Namespace
	plaintext := e2e.DeployServerPod(t, ctx, plaintextSpec)

	actorAtespace, actorName, _ := createAndResumeActorWithEgress(
		t, ctx, "egress-slow-headers", e2e.EgressFixture(),
		e2e.EgressAllowHTTPS(mitm.SvcName(), mitm.SvcName()+".cluster.local"),
		e2e.EgressAllowHTTP(plaintext.SvcName(), plaintext.SvcName()+".cluster.local"),
	)
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	plaintextURL := "http://" + plaintext.SvcName() + "/healthz"
	slowPayload, err := json.Marshal(map[string]string{"url": plaintextURL})
	if err != nil {
		t.Fatalf("marshaling /slow-headers request: %v", err)
	}

	type postResult struct {
		status int
		body   []byte
	}
	since := metav1.NewTime(time.Now().Add(-1 * time.Minute))
	pendingResult := make(chan postResult, 1)
	go func() {
		status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/slow-headers", slowPayload, notTransient)
		pendingResult <- postResult{status: status, body: body}
	}()

	// Allow the plaintext request to send its incomplete headers before issuing the MITM request.
	assertEgressGatewayConnect(t, ctx, since, actorAtespace, actorName, "80")

	mitmURL := "https://" + mitm.SvcName() + "/healthz"
	status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, mitmURL, reached)
	if status != http.StatusOK {
		t.Fatalf("fetch of %s returned HTTP %d, want 200; body: %s", mitmURL, status, body)
	}
	if got := decodeEgressFetch(t, body); got.Body != mitmBody || !got.TLS {
		t.Fatalf("fetch of %s = %+v, want verified TLS and body %q", mitmURL, got, mitmBody)
	}

	pending := <-pendingResult
	if pending.status != http.StatusOK {
		t.Fatalf("fetch of %s returned HTTP %d, want 200; body: %s", plaintextURL, pending.status, pending.body)
	}
}

// TestActorDNSRequiresPolicy: the sandbox's DNS relay denies the queries of an
// actor with no EgressPolicy or for a host outside its policy, and answers them
// once a rule in the policy matches the host, without a restart.
func TestActorDNSRequiresPolicy(t *testing.T) {
	ctx := context.Background()
	origin := egressHTTPTarget()
	target := e2e.DeployServerPod(t, ctx, origin)
	name := fmt.Sprintf("%s.%s.svc.cluster.local", origin.Name, target.Namespace)
	url := "http://" + name + "/healthz"

	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, "dns-nopolicy", e2e.EgressFixture())
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, notTransient)
	if status != http.StatusBadGateway || !isDeniedLookup(string(body), name) {
		t.Fatalf("fetch of %s by an actor with no policy returned HTTP %d, want its lookup denied; body: %s", url, status, body)
	}
	t.Logf("lookup was denied as expected: %s", body)

	// The relay fetches the policy again within seconds, so the retries below
	// see it. A wildcard rule covering the target namespace's Services allows
	// name while still refusing an unlisted host.
	wildcard := fmt.Sprintf("*.%s.svc.cluster.local", target.Namespace)
	e2e.EnsureEgressPolicy(t, ctx, e2e.GetClients(), actorRef.ToObjectRef(), e2e.EgressAllowHTTP(wildcard))
	status, body = fetchThroughEgressActorUntil(t, ctx, router, actorRef, url, reached)
	if status != http.StatusOK {
		t.Fatalf("fetch of %s after the actor was given a policy returned HTTP %d, want 200; body: %s", url, status, body)
	}

	const unlisted = "unlisted.example.com"
	status, body = fetchThroughEgressActorUntil(t, ctx, router, actorRef, "http://"+unlisted+"/healthz", notTransient)
	if status != http.StatusBadGateway || !isDeniedLookup(string(body), unlisted) {
		t.Fatalf("fetch of unlisted host %s returned HTTP %d, want its lookup denied; body: %s", unlisted, status, body)
	}
}

// isDeniedLookup reports whether body is the egress demo's report of a lookup
// of name that the DNS relay denied. The relay answers NXDOMAIN, which Go's
// resolver reports as "no such host".
func isDeniedLookup(body, name string) bool {
	return strings.Contains(body, "lookup "+name) && strings.Contains(body, "no such host")
}

// TestActorEgressHTTPSHostMismatchMITM verifies that a MITM HTTPS request
// whose Host differs from the connection's TLS SNI falls back to ext_proc
// rather than being decided locally by Envoy PEP, and is denied when the Host
// is not allowed by the actor's EgressPolicy.
func TestActorEgressHTTPSHostMismatchMITM(t *testing.T) {
	ctx := context.Background()
	dataplane := e2e.CurrentAtenetDataplane()
	const mitmBody = "mitm origin"
	mitm := e2e.DeployServerPod(t, ctx, egressHTTPSTarget("mitm-origin", mitmBody))
	_, actorName, _ := createAndResumeActorWithEgress(
		t, ctx, "egress-host-mismatch", e2e.EgressFixture(),
		e2e.EgressAllowHTTPS(mitm.SvcName(), mitm.SvcName()+".cluster.local"),
	)
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	beforeScrape, err := dataplane.ScrapeMetrics(ctx)
	if err != nil {
		t.Fatalf("scraping egress metrics before request: %v", err)
	}

	mitmURL := "https://" + mitm.SvcName() + "/healthz"
	payload := []byte(fmt.Sprintf(`{"url":%q,"host":%q}`, mitmURL, "foo.bar.com"))
	status, body := postThroughEgressActorUntil(t, ctx, router, actorRef, "/", payload, notTransient)
	if !dataplane.IsEgressPolicyDenied(status, string(body)) {
		t.Fatalf("fetch of %s with Host foo.bar.com returned HTTP %d, want an egress-policy denial; body: %s", mitmURL, status, body)
	}

	afterScrape, err := dataplane.ScrapeMetrics(ctx)
	if err != nil {
		t.Fatalf("scraping egress metrics after request: %v", err)
	}
	requestStatsDiff := dataplane.EgressRequestStats(beforeScrape, afterScrape)
	if requestStatsDiff.EgressPolicyHits < 0 {
		return
	}
	if requestStatsDiff.EgressPolicyHits < 1 {
		t.Fatalf("ate_egress.cache_hit incremented by %d, want >= 1", requestStatsDiff.EgressPolicyHits)
	}
	if requestStatsDiff.MitmExtProcCalls < 1 {
		t.Fatalf("MITM ext_proc streams_started incremented by %d, want >= 1", requestStatsDiff.MitmExtProcCalls)
	}
}

// TestActorEgressPolicyChangeToDenyAfterCacheExpiry verifies that changing an
// actor's policy to deny a previously allowed destination takes effect once the
// cached policy expires.
func TestActorEgressPolicyChangeToDenyAfterCacheExpiry(t *testing.T) {
	ctx := context.Background()
	dataplane := e2e.CurrentAtenetDataplane()
	const mitmBody = "mitm origin"
	mitm := e2e.DeployServerPod(t, ctx, egressHTTPSTarget("mitm-origin", mitmBody))
	_, actorName, _ := createAndResumeActorWithEgress(
		t, ctx, "egress-policy-change", e2e.EgressFixture(),
		e2e.EgressAllowHTTPS(mitm.SvcName(), mitm.SvcName()+".cluster.local"),
	)
	router := mustRouterClient(t, ctx)
	defer router.Close()
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForActorRoute(t, ctx, router, actorRef)

	beforeFirstScrape, err := dataplane.ScrapeMetrics(ctx)
	if err != nil {
		t.Fatalf("scraping egress metrics before first request: %v", err)
	}

	mitmURL := "https://" + mitm.SvcName() + "/healthz"
	const burst = 3
	for i := range burst {
		status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, mitmURL, reached)
		if status != http.StatusOK {
			t.Fatalf("fresh fetch %d of %s returned HTTP %d, want 200; body: %s", i, mitmURL, status, body)
		}
	}

	afterFirstScrape, err := dataplane.ScrapeMetrics(ctx)
	if err != nil {
		t.Fatalf("scraping egress Envoy metrics after first request: %v", err)
	}
	requestStatsDiff := dataplane.EgressRequestStats(beforeFirstScrape, afterFirstScrape)
	hasEnvoyStats := requestStatsDiff.EgressPolicyHits >= 0
	if hasEnvoyStats && (requestStatsDiff.EgressPolicyHits < burst || requestStatsDiff.EgressPolicyAllowed < burst) {
		t.Fatalf("fresh policy stats = %+v, want cache_hit >= %d and allowed >= %d", requestStatsDiff, burst, burst)
	}

	// Keep DNS authorized so the test verifies the gateway policy denial, not an atunnel NXDOMAIN.
	e2e.EnsureEgressPolicy(
		t, ctx, e2e.GetClients(), actorRef.ToObjectRef(),
		e2e.EgressAllowHTTP(mitm.SvcName(), mitm.SvcName()+".cluster.local"),
		e2e.EgressAllowHTTPS("foo.bar.baz"),
	)

	// Poll until the cached policy expires on both Envoy (5s) and ext_proc (10s)
	// and the updated policy denies the request.
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, body := fetchThroughEgressActorUntil(t, ctx, router, actorRef, mitmURL, notTransient)
		if isDeniedLookup(string(body), mitm.SvcName()) {
			t.Fatalf("fetch of %s failed DNS lookup instead of gateway policy denial: %s", mitmURL, body)
		}
		if dataplane.IsEgressPolicyDenied(status, string(body)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fetch of %s after policy change to deny still returned HTTP %d; body: %s", mitmURL, status, body)
		}
		time.Sleep(500 * time.Millisecond)
	}

	if hasEnvoyStats {
		afterExpiredScrape, err := dataplane.ScrapeMetrics(ctx)
		if err != nil {
			t.Fatalf("scraping egress Envoy metrics after cache expiry: %v", err)
		}
		requestStatsDiff = dataplane.EgressRequestStats(afterFirstScrape, afterExpiredScrape)
		if requestStatsDiff.MitmExtProcCalls < 1 {
			t.Fatalf("expected >= 1 ext_proc call on the MITM filter chain after policy change, got %d", requestStatsDiff.MitmExtProcCalls)
		}
	}
}

// fetchThroughEgressActorUntil is fetchThroughEgressActor with the caller
// deciding which answer is final.
func fetchThroughEgressActorUntil(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, url string, done func(status int, body []byte) bool) (int, []byte) {
	t.Helper()
	payload := []byte(fmt.Sprintf(`{"url":%q}`, url))
	return postThroughEgressActorUntil(t, ctx, router, actorRef, "/", payload, done)
}

// waitForActorRoute polls the demo app's readiness endpoint through the router
// until it answers, which is when the actor's route has reached the ingress
// dataplane.
func waitForActorRoute(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		response, err := router.Get(ctx, actorRef, "/readyz")
		if err != nil {
			t.Fatalf("GET /readyz on the egress Actor through ingress: %v", err)
		}
		response.Body.Close()
		if response.StatusCode == http.StatusOK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the egress Actor's route did not come up: GET /readyz returned HTTP %d", response.StatusCode)
		}
		time.Sleep(time.Second)
	}
}
