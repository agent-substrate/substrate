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

package dns

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
)

const (
	queriesMetric = "ate.dns.queries"
	lookupsMetric = "ate.dns.correlation.lookups"
)

// Build the eight label sets once, outside the DNS response path.
var lookupLabels = map[dnsmessage.Type]map[fakeip.LookupOutcome]metric.AddOption{
	dnsmessage.TypeA:    labelsForFamily(ateattr.DNSAddressFamilyIPv4),
	dnsmessage.TypeAAAA: labelsForFamily(ateattr.DNSAddressFamilyIPv6),
}

func labelsForFamily(family string) map[fakeip.LookupOutcome]metric.AddOption {
	labels := func(outcome string) metric.AddOption {
		return metric.WithAttributeSet(attribute.NewSet(
			ateattr.DNSAddressFamilyKey.String(family), ateattr.DNSLookupOutcomeKey.String(outcome),
		))
	}
	return map[fakeip.LookupOutcome]metric.AddOption{
		fakeip.Existing:  labels(ateattr.DNSLookupExisting),
		fakeip.Allocated: labels(ateattr.DNSLookupAllocated),
		fakeip.Evicted:   labels(ateattr.DNSLookupEvicted),
		fakeip.Exhausted: labels(ateattr.DNSLookupExhausted),
	}
}

// metrics holds the DNS relay's metric instruments. A nil *metrics is a valid
// no-op, so call sites need no guard.
type metrics struct {
	queries metric.Int64Counter
	lookups metric.Int64Counter
}

// newMetrics creates the DNS relay's metric instruments against meter.
func newMetrics(meter metric.Meter) (*metrics, error) {
	queries, err := meter.Int64Counter(
		queriesMetric,
		metric.WithUnit("{query}"),
		metric.WithDescription("Number of actor DNS queries the sandbox DNS relay checked against the actor's egress policy, by decision."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", queriesMetric, err)
	}
	lookups, err := meter.Int64Counter(
		lookupsMetric,
		metric.WithUnit("{lookup}"),
		metric.WithDescription("Number of fake address lookups by address family and outcome."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", lookupsMetric, err)
	}
	return &metrics{queries: queries, lookups: lookups}, nil
}

// withoutQueries returns m without the policy decision counter.
func (m *metrics) withoutQueries() *metrics {
	if m == nil {
		return nil
	}
	return &metrics{lookups: m.lookups}
}

// recordQuery counts one query the egress policy allowed or denied.
func (m *metrics) recordQuery(allowed bool) {
	if m == nil || m.queries == nil {
		return
	}
	decision := ateattr.DNSDecisionDenied
	if allowed {
		decision = ateattr.DNSDecisionAllowed
	}
	m.queries.Add(context.Background(), 1, metric.WithAttributes(ateattr.DNSDecisionKey.String(decision)))
}

func (m *metrics) recordLookup(qtype dnsmessage.Type, outcome fakeip.LookupOutcome) {
	if m == nil {
		return
	}
	m.lookups.Add(context.Background(), 1, lookupLabels[qtype][outcome])
}
