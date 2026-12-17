// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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

const correlationsMetric = "ate.dns.correlation.connections"

// metrics holds the egress proxy's metric instruments. A nil *metrics is a
// valid no-op, so call sites need no guard.
type metrics struct {
	correlations metric.Int64Counter
}

// newMetrics creates the egress proxy's metric instruments against meter.
func newMetrics(meter metric.Meter) (*metrics, error) {
	correlations, err := meter.Int64Counter(
		correlationsMetric,
		metric.WithUnit("{connection}"),
		metric.WithDescription("Number of actor connections to a fake DNS address, by whether atunnel still had a name for it."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", correlationsMetric, err)
	}
	return &metrics{correlations: correlations}, nil
}

// recordCorrelation counts one connection to a fake address, named or not.
func (m *metrics) recordCorrelation(named bool) {
	if m == nil {
		return
	}
	value := ateattr.DNSCorrelationUnnamed
	if named {
		value = ateattr.DNSCorrelationNamed
	}
	m.correlations.Add(context.Background(), 1, metric.WithAttributes(ateattr.DNSCorrelationKey.String(value)))
}
