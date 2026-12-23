//go:build linux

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

package atunnel

import (
	"context"
	"errors"
	"net"
	"testing"

	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

// --doh-to-pep hands the relay an exchanger, whichever side enforces the
// policy. --dns-egress-policy alone decides whether the relay checks it.
func TestActorDNSExchangerFollowsDoHToPEP(t *testing.T) {
	proxy, err := egress.New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	actor := resources.ActorAttribution{UID: "actor-uid"}

	stock := &Tunnel{Egress: proxy, cfg: Config{DNSEgressPolicy: egresspolicy.DNSEgressPolicyEnforceInAtunnel}}
	if got := stock.ActorDNSExchanger(actor); got != nil {
		t.Errorf("ActorDNSExchanger() without --doh-to-pep = %v, want nil", got)
	}
	if stock.DNSPolicyInPEP() {
		t.Errorf("DNSPolicyInPEP() in %s mode = true", egresspolicy.DNSEgressPolicyEnforceInAtunnel)
	}

	filtered := &Tunnel{Egress: proxy, cfg: Config{DNSEgressPolicy: egresspolicy.DNSEgressPolicyEnforceInAtunnel, DoHToPEP: true}}
	if filtered.ActorDNSExchanger(actor) == nil || filtered.DNSPolicyInPEP() {
		t.Errorf("%s with --doh-to-pep: want an exchanger and the relay enforcing the policy", egresspolicy.DNSEgressPolicyEnforceInAtunnel)
	}

	pep := &Tunnel{Egress: proxy, cfg: Config{DNSEgressPolicy: egresspolicy.DNSEgressPolicyEnforceInPEP, DoHToPEP: true}}
	if !pep.DNSPolicyInPEP() {
		t.Errorf("DNSPolicyInPEP() in %s mode = false", egresspolicy.DNSEgressPolicyEnforceInPEP)
	}
	exchanger := pep.ActorDNSExchanger(actor)
	if exchanger == nil {
		t.Fatal("ActorDNSExchanger() with --doh-to-pep = nil, want an exchanger")
	}
	// The exchanger is bound to the actor's egress: with none active, the
	// query has nowhere to go, and the relay answers SERVFAIL.
	if _, err := exchanger.ExchangeDNS(context.Background(), []byte("query")); !errors.Is(err, egress.ErrEgressNotActive) {
		t.Errorf("ExchangeDNS() without active egress: error = %v, want ErrEgressNotActive", err)
	}
}
