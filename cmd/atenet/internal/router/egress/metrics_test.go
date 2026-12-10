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
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/ateattr"
)

// collectDecisions returns the atenet.egress.policy.decisions count for each
// ate.egress.policy.decision.
func collectDecisions(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	got := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != policyDecisionsMetric {
				continue
			}
			if m.Unit != "{request}" {
				t.Errorf("unit = %q, want {request}", m.Unit)
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("data type = %T, want Sum[int64]", m.Data)
			}
			if !sum.IsMonotonic {
				t.Error("IsMonotonic = false, want true")
			}
			for _, dp := range sum.DataPoints {
				if dp.Attributes.Len() != 1 {
					t.Errorf("attributes = %v, want only %s", dp.Attributes.ToSlice(), ateattr.EgressPolicyDecisionKey)
				}
				v, _ := dp.Attributes.Value(ateattr.EgressPolicyDecisionKey)
				got[v.AsString()] += dp.Value
			}
		}
	}
	return got
}

// handlerWithMeter builds a Handler whose metrics feed meter.
func handlerWithMeter(t *testing.T, client *egressMockClient, meter metric.Meter) *Handler {
	t.Helper()
	h, err := New(client, nil, 0, nil, nil, nil, nil, meter)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return h
}

// TestRecordDecisionCountsGenuinePolicyDecisions: every request a policy
// allows or denies is counted once, whether the denial comes from
// lookupPolicy (no policy, no rules) or from handleRequest's own evaluation
// (SNI mismatch, no matching rule).
func TestRecordDecisionCountsGenuinePolicyDecisions(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("atenet-egress")

	denied := []struct {
		name   string
		client *egressMockClient
		md     *extproc.RequestMetadata
	}{
		{name: "no policy", client: &egressMockClient{actor: runningActor()}, md: requestMetadata("api.example.com")},
		{name: "policy with no rules", client: &egressMockClient{actor: runningActor(), policy: &ateapi.EgressPolicy{}}, md: requestMetadata("api.example.com")},
		{
			name:   "sni under no https rule",
			client: &egressMockClient{actor: runningActor(), policy: httpsPolicy("api.example.com")},
			md:     innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", map[string]string{extproc.RequestedServerNameAttribute: "evil.example"}),
		},
		{
			name:   "destination under no rule",
			client: &egressMockClient{actor: runningActor(), policy: httpPolicy("api.example.com")},
			md:     requestMetadata("evil.example"),
		},
	}
	for _, tc := range denied {
		t.Run("denied/"+tc.name, func(t *testing.T) {
			h := handlerWithMeter(t, tc.client, meter)
			if _, err := h.HandleRequestHeaders(context.Background(), tc.md); err == nil {
				t.Fatal("HandleRequestHeaders() error = nil, want a denial")
			}
		})
	}

	allowedHandler := handlerWithMeter(t, &egressMockClient{actor: runningActor(), policy: allowAllPolicy()}, meter)
	if res, err := allowedHandler.HandleRequestHeaders(context.Background(), requestMetadata("api.example.com")); err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want allowed", err)
	} else {
		wantDial(t, res, err, extproc.EgressDialName)
	}

	want := map[string]int64{
		ateattr.EgressPolicyDecisionDenied:  int64(len(denied)),
		ateattr.EgressPolicyDecisionAllowed: 1,
	}
	if diff := cmp.Diff(want, collectDecisions(t, reader)); diff != "" {
		t.Errorf("atenet.egress.policy.decisions mismatch (-want +got):\n%s", diff)
	}
}

// TestRecordDecisionSkipsNonPolicyFailures: a canceled caller or an
// unavailable control plane is not a policy decision and must not be
// counted.
func TestRecordDecisionSkipsNonPolicyFailures(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("atenet-egress")
	client := &egressMockClient{actor: runningActor(), policyErr: status.Error(codes.Unavailable, "down")}
	h := handlerWithMeter(t, client, meter)

	if _, err := h.HandleRequestHeaders(context.Background(), requestMetadata("api.example.com")); err == nil {
		t.Fatal("HandleRequestHeaders() error = nil, want a lookup failure")
	}

	if got := collectDecisions(t, reader); len(got) != 0 {
		t.Errorf("decisions = %v, want none recorded", got)
	}
}
