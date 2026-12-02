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
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// egressWebSocketResponse mirrors observations returned by the actor. The
// outer HTTP status is already checked before these protocol assertions run.
type egressWebSocketResponse struct {
	StatusCode    int                      `json:"statusCode"`
	Protocol      string                   `json:"protocol"`
	HandshakeBody string                   `json:"handshakeBody"`
	TLS           bool                     `json:"tls"`
	Messages      []egressWebSocketMessage `json:"messages"`
	Error         string                   `json:"error"`
}

type egressWebSocketMessage struct {
	Type    int    `json:"type"`
	Message string `json:"message"`
}

// websocketTextMessage is the RFC 6455 text frame opcode the actor reports.
const websocketTextMessage = 1

// An http rule naming the origin allows ws:// to it. The same server is
// refused by its address, which the rule does not name.
func TestActorEgressWebSocket(t *testing.T) {
	ctx := t.Context()
	target, address, _ := prepareProtocolOrigin(t, ctx, e2e.ServerPod{
		Name: "ws-origin", ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args: []string{"websocket", "--echo"}, Port: 80, TargetPort: 8080, HealthPath: "/readyz",
	}, false)
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("splitting origin address %q: %v", address, err)
	}
	actorName, router, actorRef := prepareEgressWebSocketActor(t, ctx, "ws", e2e.EgressAllowHTTP(host))
	if e2e.IsAgentGateway() {
		assertEgressWebSocketRefused(t, ctx, router, actorRef, "ws://"+address+"/ws")
		return
	}
	since := metav1.NewTime(time.Now().Add(-time.Minute))
	assertEgressWebSocket(t, ctx, router, actorRef, "ws://"+address+"/ws", false)
	assertProtocolGateway(t, ctx, since, actorName, target.Address())

	byAddress := "ws://" + target.Address() + "/ws"
	got := openEgressWebSocket(t, ctx, router, actorRef, byAddress, http.StatusBadGateway)
	if !e2e.CurrentAtenetDataplane().IsEgressPolicyDenied(got.StatusCode, got.HandshakeBody) || len(got.Messages) != 0 {
		t.Errorf("WebSocket to %s = %+v; want an egress-policy denial and no echoes", byAddress, got)
	}
}

// An https rule naming the origin allows wss:// to it. The origin prefers
// HTTP/2, so the handshake succeeds only if the gateway sends it upstream over
// HTTP/1.1.
func TestActorEgressSecureWebSocket(t *testing.T) {
	ctx := t.Context()
	target, address, _ := prepareProtocolOrigin(t, ctx, e2e.ServerPod{
		Name: "wss-origin", ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args: []string{"websocket", "--echo"}, Port: 80, TargetPort: 8080, TLSPort: 443, HealthPath: "/readyz",
	}, true)
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("splitting origin address %q: %v", address, err)
	}
	actorName, router, actorRef := prepareEgressWebSocketActor(t, ctx, "wss", e2e.EgressAllowHTTPS(host))
	if e2e.IsAgentGateway() {
		assertEgressWebSocketRefused(t, ctx, router, actorRef, "wss://"+address+"/ws")
		return
	}
	since := metav1.NewTime(time.Now().Add(-time.Minute))
	assertEgressWebSocket(t, ctx, router, actorRef, "wss://"+address+"/ws", true)
	assertProtocolGateway(t, ctx, since, actorName, target.TLSAddress())
}

// prepareEgressWebSocketActor resumes an egress actor whose policy is rule
// alone, and waits until the router reaches it.
func prepareEgressWebSocketActor(t *testing.T, ctx context.Context, prefix string, rule *ateapi.EgressRule) (string, *e2e.RouterClient, resources.ActorRef) {
	t.Helper()
	_, actorName, _ := createAndResumeActorWithEgress(t, ctx, prefix, egressFixture(), rule)
	router := mustRouterClient(t, ctx)
	t.Cleanup(func() { router.Close() })
	actorRef := resources.ActorRef{Atespace: networkingAtespace, Name: actorName}
	waitForRouteReady(t, "egress actor ingress readiness", func() (*http.Response, error) { return router.Get(ctx, actorRef, "/readyz") })
	return actorName, router, actorRef
}

// egressWebSocketMessages are what the actor sends on each WebSocket it opens.
var egressWebSocketMessages = []string{"first", "second", "third", "fourth", "fifth"}

// openEgressWebSocket has the actor open a WebSocket to url and send
// egressWebSocketMessages, and returns what the actor observed. wantStatus is
// the status of the actor's own answer: 200 when every message was echoed,
// 502 otherwise.
func openEgressWebSocket(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, url string, wantStatus int) egressWebSocketResponse {
	t.Helper()
	raw := postEgressWithStatus(t, ctx, router, actorRef, "/websocket", map[string]any{"url": url, "messages": egressWebSocketMessages}, wantStatus)
	var got egressWebSocketResponse
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decoding WebSocket observation: %v", err)
	}
	return got
}

// assertEgressWebSocket opens a WebSocket from the actor to url, which the
// actor's policy allows, and checks the echoes.
func assertEgressWebSocket(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, url string, wantTLS bool) {
	t.Helper()
	got := openEgressWebSocket(t, ctx, router, actorRef, url, http.StatusOK)
	if got.Error != "" || got.StatusCode != http.StatusSwitchingProtocols || got.TLS != wantTLS {
		t.Errorf("WebSocket to %s = %+v; want a 101 handshake with verified TLS = %v", url, got, wantTLS)
	}
	want := make([]egressWebSocketMessage, len(egressWebSocketMessages))
	for i, message := range egressWebSocketMessages {
		want[i] = egressWebSocketMessage{Type: websocketTextMessage, Message: message}
	}
	if !slices.Equal(got.Messages, want) {
		t.Errorf("WebSocket echoes from %s = %+v, want %+v", url, got.Messages, want)
	}
}

// assertEgressWebSocketRefused opens a WebSocket from the actor to url on
// agentgateway, which does not carry WebSocket: the handshake must get 403
// before the origin sees a message.
// TODO: Run the rest of each test on agentgateway once it carries WebSocket.
func assertEgressWebSocketRefused(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, url string) {
	t.Helper()
	got := openEgressWebSocket(t, ctx, router, actorRef, url, http.StatusBadGateway)
	if got.StatusCode != http.StatusForbidden || got.HandshakeBody != "WebSocket egress is not supported" || got.Error == "" || len(got.Messages) != 0 {
		t.Errorf("WebSocket to %s = %+v; want a handshake refused with 403 and no echoes", url, got)
	}
}
