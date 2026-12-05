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
	"fmt"

	"go.opentelemetry.io/otel/metric"

	"go.ate.dev/substrate/internal/ateattr"
)

const policyDecisionsMetric = "atenet.egress.policy.decisions"

// metrics holds the egress handler's metric instruments. A nil *metrics is a
// valid no-op, so call sites need no guard.
type metrics struct {
	decisions metric.Int64Counter
}

// newMetrics creates the egress handler's metric instruments against meter.
func newMetrics(meter metric.Meter) (*metrics, error) {
	decisions, err := meter.Int64Counter(
		policyDecisionsMetric,
		metric.WithUnit("{request}"),
		metric.WithDescription("Number of egress requests atenet-egress checked against the actor's egress policy, by decision."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", policyDecisionsMetric, err)
	}
	return &metrics{decisions: decisions}, nil
}

// recordDecision counts one request the egress policy allowed or denied. A
// lookup that fails for a reason other than the policy itself (the caller gave
// up, or the control plane is unavailable) is not a decision and must not be
// recorded here.
func (m *metrics) recordDecision(allowed bool) {
	if m == nil {
		return
	}
	decision := ateattr.EgressPolicyDecisionDenied
	if allowed {
		decision = ateattr.EgressPolicyDecisionAllowed
	}
	m.decisions.Add(context.Background(), 1, metric.WithAttributes(ateattr.EgressPolicyDecisionKey.String(decision)))
}
