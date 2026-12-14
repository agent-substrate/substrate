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

// Package egressmitm e2e-tests the trust half of MITM'd egress TLS (#871):
// an actor that projects the egress trust bundle can complete a TLS
// handshake with the egress gateway's per-SNI minted leaf, using
// ONLY the projected anchors. See TestActorEgressMITMTrust for the proof
// structure and how to run this locally.
package egressmitm

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

const probeTemplate = "probe"

var probeNamespace string

// TestActorEgressMITMTrust proves an actor can do TLS through the MITM
// egress gateway using only the projected trust bundle. The origins run in the
// cluster and serve certificates from the service-DNS signer, which the
// gateway trusts once hack/setup-e2e-egress-tls-kind.sh has run and the
// probe's bundle does not:
//
//   - positive: /fetch with roots=bundle succeeds — the gateway's per-SNI
//     minted leaf (signed from the egress-mitm-ca-pool) validates against
//     the anchors atelet projected from the reconciler-published bundle.
//     The bundle holds no service-DNS CA, so a pass certifies interception
//     is on.
//   - negative: /fetch trusting only the service-DNS CA fails certificate
//     verification — the actor saw the minted leaf, not the origin's own
//     certificate (were the traffic relayed, this fetch would succeed, and
//     the positive case would be meaningless).
//
// CI runs this in both lanes (see pr-workflow.yaml) — once per sandbox class,
// since trust delivery differs per class (gVisor RO bind vs the micro-VM
// unified virtio-fs share). Locally:
//
//	hack/setup-e2e-egress-tls-kind.sh
//	hack/run-e2e-kind.sh ./internal/e2e/suites/egressmitm -v -args --no-color
//	E2E_SANDBOX_CLASS=microvm hack/run-e2e-kind.sh ./internal/e2e/suites/egressmitm -v -args --no-color
func TestActorEgressMITMTrust(t *testing.T) {
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	// Ensure, never replace: the gateway signs with the pool mounted into its
	// pod, and kubelet propagates Secret updates into that mount on
	// its own schedule — replacing the pool here would race the propagation
	// and flake the handshake. The install created the pool; we
	// only wait for the reconciler-derived bundle so actor start can resolve
	// the projection. (DeployProbe ensures too; this makes the dependency
	// explicit and fails with the clearer message when the reconciler is
	// missing.)
	e2e.EnsureEgressTrustBundle(t, ctx, clients)

	// One pod answers http and https for the intercepted name; passthrough is
	// decided by name, so it needs an origin of its own.
	mitm := e2e.DeployServerPod(t, ctx, originSpec("mitm-origin"))
	passthroughSpec := originSpec("passthrough-origin")
	passthroughSpec.Namespace = mitm.Namespace
	passthrough := e2e.DeployServerPod(t, ctx, passthroughSpec)
	clientCertSpec := originSpec("client-cert-origin")
	clientCertSpec.Namespace = mitm.Namespace
	clientCertSpec.Args = append(clientCertSpec.Args, "--request-client-cert")
	clientCertOrigin := e2e.DeployServerPod(t, ctx, clientCertSpec)
	originRoots := "ca=" + url.QueryEscape(e2e.ServiceDNSTrustBundle(t, ctx, clients))

	probeNamespace, _ = e2e.DeployProbe(t, "egressmitm", e2e.WithTrustBundle(), e2e.WithSystemRoots())

	// Naming only the origins lets the same actor show a denial. The
	// passthrough origin's fully qualified alias is allowed on 8443 only,
	// while the probe dials 443.
	const id = "probe-mitm"
	createAndResumeActor(t, ctx, clients, id,
		e2e.EgressAllowHTTP(mitm.SvcName(), mitm.SvcName()+".cluster.local"),
		e2e.EgressAllowHTTPS(mitm.SvcName()),
		e2e.EgressAllowPassthrough(passthrough.SvcName()),
		e2e.EgressAllowPassthroughOnPorts([]int32{8443}, passthrough.SvcName()+".cluster.local"),
		clientCertRule(clientCertOrigin),
	)
	waitForActorState(t, ctx, clients, probeNamespace, id, ateapi.ActorState_ACTOR_STATE_RUNNING)

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	origin := "https://" + mitm.SvcName() + "/healthz"

	pos := fetchUntilReached(t, ctx, rc, id, origin, "bundle", reachWindow)
	if pos.Error != "" {
		t.Fatalf("TLS through the MITM egress gateway with the projected trust bundle failed: %s — the projected anchors did not validate the gateway's minted leaf (or interception/minting is broken)", pos.Error)
	}
	if pos.Status != "200" {
		t.Fatalf("fetch %s via projected bundle: status %s, want 200 (a 5xx is the gateway failing to reach or trust the origin; has hack/setup-e2e-egress-tls-kind.sh run?) body %q", origin, pos.Status, pos.Body)
	}

	neg := probeFetch(t, ctx, rc, id, origin, "pem", originRoots)
	if neg.Error == "" {
		t.Errorf("fetch trusting only the origin's CA unexpectedly succeeded (status %s): the actor saw the origin's own certificate — is the egress gateway actually terminating TLS?", neg.Status)
	} else if !strings.Contains(neg.Error, "certificate") && !strings.Contains(neg.Error, "x509") {
		t.Errorf("fetch trusting only the origin's CA failed, but not with a certificate-verification error: %s", neg.Error)
	}

	// A port in the Host is never dialed: no rule checked it. The gateway
	// dials the Host's name on the port the actor dialed, and nothing answers
	// on port 1.
	for _, tc := range []struct{ origin, dial string }{
		{origin: "https://" + mitm.SvcName() + ":1/healthz", dial: mitm.TLSAddress()},
		{origin: "http://" + mitm.SvcName() + ":1/healthz", dial: mitm.Address()},
	} {
		res := probeFetch(t, ctx, rc, id, tc.origin, "bundle", "dial="+url.QueryEscape(tc.dial))
		switch {
		case res.Error != "":
			t.Errorf("fetch of %s dialed at %s failed: %s", tc.origin, tc.dial, res.Error)
		case res.Status != "200":
			t.Errorf("fetch of %s dialed at %s: status %s, want 200 — the gateway dialed the port in the Host instead of the one the actor dialed", tc.origin, tc.dial, res.Status)
		}
	}

	// The gateway relays passthrough TLS unread, so the origin's own
	// certificate must validate against its CA alone. That is also the proof it
	// was not intercepted.
	passthroughOrigin := "https://" + passthrough.SvcName() + "/healthz"
	pt := fetchUntilReached(t, ctx, rc, id, passthroughOrigin, "pem", reachWindow, originRoots)
	if pt.Error != "" {
		t.Fatalf("TLS passthrough to %s failed: %s — the origin's certificate did not validate against its CA, so the connection was intercepted, misrouted, or closed", passthroughOrigin, pt.Error)
	}
	if pt.Status != "200" {
		t.Fatalf("passthrough fetch %s: status %s, want 200; body %q", passthroughOrigin, pt.Status, pt.Body)
	}

	// The gateway dials the name the SNI claims.
	unreachable := unreachableAddress(mitm.ClusterIP)
	bySNI := fetchUntilReached(t, ctx, rc, id, passthroughOrigin, "pem", reachWindow, originRoots, "dial="+url.QueryEscape(unreachable))
	switch {
	case bySNI.Error != "":
		t.Errorf("TLS passthrough to %s dialed at %s failed: %s — the gateway dialed the actor's address instead of resolving the SNI", passthroughOrigin, unreachable, bySNI.Error)
	case bySNI.Status != "200":
		t.Errorf("passthrough fetch %s dialed at %s: status %s, want 200", passthroughOrigin, unreachable, bySNI.Status)
	}

	// Each name is an origin's fully qualified alias: only the wrong-port rule
	// lists the first and none lists the second. Neither may complete TLS.
	// Certificate-verification failures must not count as policy refusals.
	// The dial bypasses DNS.
	for _, tc := range []struct{ name, origin, dial string }{
		{"passthrough rule excludes port 443", "https://" + passthrough.SvcName() + ".cluster.local/healthz", passthrough.TLSAddress()},
		{"host outside the policy", "https://" + mitm.SvcName() + ".cluster.local/healthz", mitm.TLSAddress()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			denied := probeFetch(t, ctx, rc, id, tc.origin, "bundle", "dial="+url.QueryEscape(tc.dial))
			if denied.TLSHandshake != "closed" || denied.Status != "" || denied.Error == "" {
				t.Errorf("fetch of %s: handshake %q, status %q, error %q; want connection closed during TLS with no HTTP response", tc.origin, denied.TLSHandshake, denied.Status, denied.Error)
			}
		})
	}

	// The rule for this origin presents an actor certificate and binds the
	// injected actor JWT to it. The origin reports what it received.
	t.Run("rule presents the actor's client certificate", func(t *testing.T) {
		e2e.RequirePreview(t, preview.GateEgressClientCertificates)
		if os.Getenv(e2e.AtenetDataplaneEnv) == "agentgateway" {
			t.Log("upstream client certificates are only supported on the Envoy dataplane")
			return
		}
		origin := "https://" + clientCertOrigin.SvcName() + "/clientcert"
		res := fetchUntilReached(t, ctx, rc, id, origin, "bundle", reachWindow, "header="+url.QueryEscape("Authorization:placeholder"))
		if res.Error != "" || res.Status != "200" {
			t.Fatalf("fetch %s: status %q, error %q, body %q", origin, res.Status, res.Error, res.Body)
		}
		var got struct {
			URIs          []string `json:"uris"`
			SHA256        string   `json:"sha256"`
			Authorization string   `json:"authorization"`
		}
		if err := json.Unmarshal([]byte(res.Body), &got); err != nil {
			t.Fatalf("decoding %s: %v (body %q)", origin, err, res.Body)
		}
		want := resources.ActorSPIFFEID(resources.ActorRef{Atespace: probeNamespace, Name: id}).String()
		if len(got.URIs) != 1 || got.URIs[0] != want {
			t.Fatalf("origin saw a client certificate with URIs %q, want [%s]", got.URIs, want)
		}
		if bound := jwtCertificateDigest(t, got.Authorization); bound != got.SHA256 {
			t.Errorf("actor JWT is bound to %q, want the presented certificate's %q", bound, got.SHA256)
		}
	})

	// With every origin in the cluster, no fetch here verifies a public
	// certificate, so check that atelet merged its WebPKI roots into the
	// projected bundle, as the egress demo's template asks it to.
	t.Run("projected bundle holds the system roots", func(t *testing.T) {
		if !holdsCertificate(t, probeTrust(t, ctx, rc, id), systemRoot) {
			t.Errorf("the probe's projected trust bundle has no certificate for %q; atelet did not merge %s into it", systemRoot, "system-roots.ate.dev")
		}
	})
}

// originSpec is an origin answering /healthz over https and http alike.
func originSpec(name string) e2e.ServerPod {
	return e2e.ServiceDNSTLS(e2e.ServerPod{
		Name:       name,
		ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args:       []string{"http"},
	})
}

const (
	// systemRoot is the common name of a WebPKI root atelet's image ships.
	systemRoot = "ISRG Root X1"
)

func unreachableAddress(originIP string) string {
	if net.ParseIP(originIP).To4() == nil {
		return "[2001:db8::1]:443"
	}
	return "240.0.0.1:443"
}

func TestUnreachableAddressMatchesOriginFamily(t *testing.T) {
	for _, tc := range []struct {
		origin string
		want   string
	}{
		{origin: "10.96.0.1", want: "240.0.0.1:443"},
		{origin: "fd00:10:96::1", want: "[2001:db8::1]:443"},
	} {
		if got := unreachableAddress(tc.origin); got != tc.want {
			t.Errorf("unreachableAddress(%q) = %q, want %q", tc.origin, got, tc.want)
		}
	}
}

type fetchResponse struct {
	Status       string `json:"status"`
	Error        string `json:"error"`
	Body         string `json:"body"`
	TLSHandshake string `json:"tls_handshake"`
}

// reachWindow bounds the retries of a fetch that must return 200.
const reachWindow = 2 * time.Minute

// fetchUntilReached is probeFetch for a fetch that must return 200. It retries
// transient failures for up to window, then returns the last result for the
// caller to fail on. A denial or any other final status returns at once.
// The failures it rides out:
//
//   - a certificate error: the gateway signs with the pool mounted into its
//     pod, and kubelet propagates Secret contents into that mount on its own
//     schedule (up to ~1 minute). In CI the pool predates the gateway pod,
//     but a LOCAL rerun can recreate the pool moments before this fetch (a
//     prior run's cleanup deleted it), leaving the gateway briefly signing
//     with the old CA;
//   - any other transport error, and a 5xx: the actor's route, the gateway's
//     path to the origin, or its trust in the origin's CA is still
//     propagating.
//
// It never skips. Reaching the origins is part of what the lane proves, and a
// skip would report that as a pass (docs/dev/best-practices/ci-fail-closed.md).
func fetchUntilReached(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, origin, roots string, window time.Duration, extraParams ...string) fetchResponse {
	t.Helper()
	deadline := time.Now().Add(window)
	for {
		resp := probeFetch(t, ctx, rc, id, origin, roots, extraParams...)
		if !transientFailure(resp) || time.Now().After(deadline) {
			return resp
		}
		t.Logf("fetch of %s: transient failure (status %q, error %q), retrying", origin, resp.Status, resp.Error)
		time.Sleep(5 * time.Second)
	}
}

// transientFailure reports whether fetchUntilReached should retry resp.
func transientFailure(resp fetchResponse) bool {
	return resp.Error != "" || strings.HasPrefix(resp.Status, "5")
}

// probeFetch asks the probe to fetch origin with the given roots mode;
// extraParams are further query parameters, already encoded.
// Router-level failures are retried for up to 30s (a resume can return
// before the route reaches the router's xDS snapshot); probe-level TLS
// failures are results, returned for the caller to assert on.
func probeFetch(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, origin, roots string, extraParams ...string) fetchResponse {
	t.Helper()
	path := "/fetch?roots=" + roots + "&url=" + url.QueryEscape(origin)
	for _, p := range extraParams {
		path += "&" + p
	}
	ref := resources.ActorRef{Atespace: probeNamespace, Name: id}

	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := rc.Get(ctx, ref, path)
		if err != nil {
			t.Fatalf("GET %s for %q: %v", path, id, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading %s response for %q: %v", path, id, readErr)
		}
		if resp.StatusCode == http.StatusOK {
			var out fetchResponse
			if err := json.Unmarshal(body, &out); err != nil {
				t.Fatalf("decoding %s response for %q: %v (body %q)", path, id, err, body)
			}
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s for %q: status %d, body %q", path, id, resp.StatusCode, body)
		}
		time.Sleep(2 * time.Second)
	}
}

// probeTrust returns the trust bundle the probe's /whoami reads from its
// projected trust file.
func probeTrust(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id string) string {
	t.Helper()
	ref := resources.ActorRef{Atespace: probeNamespace, Name: id}
	resp, err := rc.Get(ctx, ref, "/whoami")
	if err != nil {
		t.Fatalf("GET /whoami for %q: %v", id, err)
	}
	defer resp.Body.Close()
	var who struct {
		Trust string `json:"trust"`
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&who); err != nil {
		t.Fatalf("decoding /whoami for %q (status %d): %v", id, resp.StatusCode, err)
	}
	if who.Trust == "" {
		t.Fatalf("/whoami for %q returned no trust bundle; error: %s", id, who.Error)
	}
	return who.Trust
}

// holdsCertificate reports whether bundle has a certificate whose subject
// common name is commonName.
func holdsCertificate(t *testing.T, bundle, commonName string) bool {
	t.Helper()
	for rest := []byte(bundle); ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return false
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatalf("parsing a certificate in the trust bundle: %v", err)
		}
		if cert.Subject.CommonName == commonName {
			return true
		}
	}
}

// jwtCertificateDigest returns the cnf.x5t#S256 claim of the bearer token in
// authorization. The signature is not checked: the gateway minted the token,
// and only the binding is under test.
func jwtCertificateDigest(t *testing.T, authorization string) string {
	t.Helper()
	token, ok := strings.CutPrefix(authorization, "Bearer ")
	parts := strings.Split(token, ".")
	if !ok || len(parts) != 3 {
		t.Fatalf("Authorization %q is not a bearer JWT", authorization)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decoding the JWT payload: %v", err)
	}
	var claims struct {
		Cnf struct {
			X5tS256 string `json:"x5t#S256"`
		} `json:"cnf"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("decoding the JWT claims: %v", err)
	}
	return claims.Cnf.X5tS256
}

// clientCertRule allows https to origin. With the EgressClientCertificates
// preview gate, the gateway presents the actor's certificate there and injects
// an actor JWT bound to it.
func clientCertRule(origin e2e.Server) *ateapi.EgressRule {
	// The probe resolves the name through the cluster.local search domain.
	rule := e2e.EgressAllowHTTPS(origin.SvcName(), origin.SvcName()+".cluster.local")
	if e2e.PreviewEnabled(preview.GateEgressClientCertificates) {
		rule.Https.TlsEffects = &ateapi.HttpsUpstreamTlsEffects{ClientCertificate: &ateapi.ClientCertificateSource{
			ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384},
		}}
		rule.Https.Effects = &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{
			Header:   "Authorization",
			Prefix:   "Bearer ",
			ActorJwt: &ateapi.ActorJwtSource{Audiences: []string{"https://" + origin.SvcName()}, ExpirationSeconds: 900},
		}}}
	}
	return rule
}

// createAndResumeActor mirrors the identity suite's self-healing actor
// lifecycle (actor records outlive the fixture namespace); DeployProbe has
// already waited for the template's golden snapshot. rules are the actor's
// egress policy.
func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, id string, rules ...*ateapi.EgressRule) {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}
	_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
	_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref})
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: probeNamespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: probeNamespace, Name: probeTemplate},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", id, err)
	}
	// The gateway refuses every tunnel for an actor without a policy.
	e2e.EnsureEgressPolicy(t, ctx, clients, ref, rules...)
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
		if _, err := clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: DeleteActor %q failed, actor leaked (remove with: kubectl ate delete actor %s -a %s): %v", id, id, probeNamespace, err)
		}
	})
	if _, err := clients.SubstrateAPI.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor %q: %v", id, err)
	}
}

func waitForActorState(t *testing.T, ctx context.Context, clients *e2e.Clients, atespace, actorName string, want ateapi.ActorState) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: atespace, Name: actorName},
		})
		if err == nil && resp.GetStatus().GetState() == want {
			return
		}
		time.Sleep(1 * time.Second)
	}
	t.Fatalf("timed out waiting for actor %q to reach state %v", actorName, want)
}
