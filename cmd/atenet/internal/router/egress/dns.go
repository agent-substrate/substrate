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

package egress

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

// dnsQueryPath is the path of a DNS over HTTPS request (RFC 8484). It must
// match DOH_PATH in the egress-policy dynamic module and DoHPath in
// internal/atunnel/dns/protocol.
const dnsQueryPath = "/dns-query"

// isDNSQuery reports whether the request is an actor's DNS query, which
// atunnel sends as GET /dns-query with --doh-to-pep.
func isDNSQuery(md *extproc.RequestMetadata) bool {
	if md.Method != http.MethodGet {
		return false
	}
	rest, ok := strings.CutPrefix(md.Path, dnsQueryPath)
	return ok && (rest == "" || rest[0] == '?')
}

// handleDNSQuery returns the policy the egress-policy dynamic module needs to
// answer an actor's DNS query. Envoy calls it only when the module has no
// fresh policy for the actor in its store, or its cache is disabled.
//
// It does not read the DNS message, decide the name, or resolve anything: the
// module does all three. It authenticates the actor exactly as a CONNECT is
// authenticated and returns the actor's full policy as the same policy_json
// metadata a CONNECT returns, so the module's policy-store filter stores it
// and every later query within the cache TTL is answered without a callout.
//
// An actor with no policy, or a policy with no rules, gets an empty rule
// list, not the 403 a CONNECT gets. A stored empty policy is what lets the
// module answer NXDOMAIN to such an actor without calling out again; a 403
// would leave nothing to store and cost a callout per query.
func (h *Handler) handleDNSQuery(ctx context.Context, md *extproc.RequestMetadata, leg string) (extproc.Result, error) {
	actorRef, _, err := h.authenticateActor(ctx, md)
	if err != nil {
		return extproc.Result{}, err
	}
	ref := resources.ActorRef{Atespace: actorRef.Atespace, Name: actorRef.Name}

	policy, err := h.dnsPolicy(ctx, leg, ref)
	if err != nil {
		return extproc.Result{}, err
	}
	// The policy must always be in the answer: the policy-store filter drops
	// the actor's entry, which the MITM leg also reads, when it is missing.
	dynamicMetadata, err := metadataAnswerWithPolicy(nil, policy)
	if err != nil {
		return extproc.Result{}, err
	}
	slog.DebugContext(ctx, "egress policy returned for a DNS query", slog.Any("actor", ref), slog.String("leg", leg))
	res := allow()
	res.DynamicMetadata = dynamicMetadata
	return res, nil
}

// dnsPolicy returns the actor's policy for a DNS query: nil when the actor
// has no policy. Every error it returns is already a client-facing denial.
func (h *Handler) dnsPolicy(ctx context.Context, leg string, ref resources.ActorRef) (*egresspolicy.Policy, error) {
	policy, err := h.policies.get(ctx, ref)
	switch {
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return nil, extproc.WrapReqError(envoy_type.StatusCode_RequestTimeout, err, "egress request canceled")
	case errors.Is(err, errNoPolicy):
		return nil, nil
	case err != nil:
		// The control plane failed, not the actor: 503, which atunnel turns
		// into SERVFAIL, and nothing is stored.
		slog.ErrorContext(ctx, "egress policy lookup failed", slog.Any("actor", ref), slog.String("leg", leg), slog.Any("err", err))
		return nil, extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, "egress unavailable: policy lookup failed")
	}
	return policy, nil
}
