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

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// AtenetDataplaneEnv selects the dataplane exercised by an e2e lane.
const AtenetDataplaneEnv = "E2E_ATENET_DATAPLANE"

// AtenetDataplane captures the observable differences between the supported
// atenet dataplanes. Suites use these operations rather than branching on the
// selected implementation.
type AtenetDataplane interface {
	NewParkingObserver(context.Context) (ParkingObserver, error)
	IsRetryableParkingBudgetExhaustion(status int, body string) bool
	ParkingBudgetStatus() int
	IsEgressPolicyDenied(status int, body string) bool
	// InjectsExchangedTokens reports whether the dataplane injects the
	// credentials of token_exchange entries. One that does not denies the
	// request with 403.
	InjectsExchangedTokens() bool
	PlatformMetricPrefixes([]string) []string
	RouteDurationSeen(context.Context, string) (bool, error)
	EgressCollectorTelemetrySeen(string) bool
	ScrapeMetrics(context.Context) (string, error)
	EgressConnectStats(before, after string) EgressConnectStats
	EgressRequestStats(before, after string) EgressRequestStats
	// SupportsIngressCache reports whether the dataplane implements the
	// IngressCache preview gate.
	SupportsIngressCache() bool
}

// EgressConnectStats holds the delta of egress CONNECT connections and requests
// observed between two metric scrapes. A value of -1 indicates that the
// dataplane does not report the counter.
type EgressConnectStats struct {
	Connections int
	Requests    int
}

// EgressRequestStats holds the delta of stats from processing requests decapsulated
// from the outer CONNECT request. A value of -1 indicates that the
// dataplane does not report the stat.
type EgressRequestStats struct {
	MitmExtProcCalls                      int
	EgressPolicyHits                      int
	EgressPolicyMisses                    int
	EgressPolicyAllowed                   int
	EgressPolicyRejected                  int
	EgressPolicyChangeForActiveConnection int
}

// CurrentAtenetDataplane returns the implementation selected for this test
// process. Envoy remains the default to match installation defaults.
func CurrentAtenetDataplane() AtenetDataplane {
	if os.Getenv(AtenetDataplaneEnv) == "agentgateway" {
		return agentGatewayAtenetDataplane{}
	}
	return envoyAtenetDataplane{}
}

// ParkingObserver waits for the dataplane's active parked-request gauge.
type ParkingObserver interface {
	WaitForCount(context.Context, func(int) bool) (int, error)
	Close()
}

type envoyAtenetDataplane struct{}

func (envoyAtenetDataplane) NewParkingObserver(ctx context.Context) (ParkingObserver, error) {
	return NewStatuszClient(ctx)
}

func (envoyAtenetDataplane) IsRetryableParkingBudgetExhaustion(status int, body string) bool {
	return status == http.StatusServiceUnavailable && strings.Contains(body, "no worker has room for the actor")
}

func (envoyAtenetDataplane) ParkingBudgetStatus() int { return http.StatusServiceUnavailable }

func (envoyAtenetDataplane) IsEgressPolicyDenied(status int, body string) bool {
	return isEgressPolicyDenied(status, body)
}

func isEgressPolicyDenied(status int, body string) bool {
	return (status == http.StatusForbidden && (strings.Contains(body, "egress denied") || strings.Contains(body, "actor egress policy denied"))) ||
		(status == http.StatusBadGateway && strings.Contains(body, "request failed"))
}

func (envoyAtenetDataplane) InjectsExchangedTokens() bool { return true }

func (envoyAtenetDataplane) PlatformMetricPrefixes(prefixes []string) []string { return prefixes }

func (envoyAtenetDataplane) SupportsIngressCache() bool { return true }

func (envoyAtenetDataplane) RouteDurationSeen(_ context.Context, collectorScrape string) (bool, error) {
	return len(MissingPlatformMetrics(collectorScrape, []string{"atenet_router_route_duration"})) == 0, nil
}

func (envoyAtenetDataplane) EgressCollectorTelemetrySeen(collectorScrape string) bool {
	return CollectorHasService(collectorScrape, "atenet-egress")
}

func (envoyAtenetDataplane) ScrapeMetrics(ctx context.Context) (string, error) {
	return ScrapeEgressEnvoyMetrics(ctx)
}

func (envoyAtenetDataplane) EgressConnectStats(before, after string) EgressConnectStats {
	beforeStats := parseEnvoyEgressConnectMetrics(before)
	afterStats := parseEnvoyEgressConnectMetrics(after)
	return EgressConnectStats{
		Connections: afterStats.Connections - beforeStats.Connections,
		Requests:    afterStats.Requests - beforeStats.Requests,
	}
}

func (envoyAtenetDataplane) EgressRequestStats(before, after string) EgressRequestStats {
	beforeStats := parseEnvoyEgressRequestMetrics(before)
	afterStats := parseEnvoyEgressRequestMetrics(after)
	return EgressRequestStats{
		MitmExtProcCalls:                      afterStats.MitmExtProcCalls - beforeStats.MitmExtProcCalls,
		EgressPolicyHits:                      afterStats.EgressPolicyHits - beforeStats.EgressPolicyHits,
		EgressPolicyMisses:                    afterStats.EgressPolicyMisses - beforeStats.EgressPolicyMisses,
		EgressPolicyAllowed:                   afterStats.EgressPolicyAllowed - beforeStats.EgressPolicyAllowed,
		EgressPolicyRejected:                  afterStats.EgressPolicyRejected - beforeStats.EgressPolicyRejected,
		EgressPolicyChangeForActiveConnection: afterStats.EgressPolicyChangeForActiveConnection - beforeStats.EgressPolicyChangeForActiveConnection,
	}
}

func parseEnvoyEgressConnectMetrics(scrape string) EgressConnectStats {
	var stats EgressConnectStats
	for line := range strings.SplitSeq(scrape, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.Contains(line, `envoy_http_conn_manager_prefix="egress_connect"`) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		switch {
		case strings.HasPrefix(line, "envoy_http_downstream_cx_http2_total{"):
			stats.Connections += int(val)
		case strings.HasPrefix(line, "envoy_http_downstream_rq_xx{") &&
			strings.Contains(line, `envoy_response_code_class="2"`):
			stats.Requests += int(val)
		}
	}
	return stats
}

func parseEnvoyEgressRequestMetrics(scrape string) EgressRequestStats {
	var stats EgressRequestStats
	for line := range strings.SplitSeq(scrape, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		switch strings.TrimSuffix(metricNameFromLine(line), "_total") {
		case "envoy_http_ext_proc_egress_policy_mitm_streams_started":
			stats.MitmExtProcCalls += int(val)
		case "envoy_dynamicmodulescustom_ate_egress_cache_hit", "envoy_ate_egress_cache_hit":
			stats.EgressPolicyHits += int(val)
		case "envoy_dynamicmodulescustom_ate_egress_cache_miss", "envoy_ate_egress_cache_miss":
			stats.EgressPolicyMisses += int(val)
		case "envoy_dynamicmodulescustom_ate_egress_allowed", "envoy_ate_egress_allowed":
			stats.EgressPolicyAllowed += int(val)
		case "envoy_dynamicmodulescustom_ate_egress_rejected", "envoy_ate_egress_rejected":
			stats.EgressPolicyRejected += int(val)
		case "envoy_dynamicmodulescustom_ate_egress_policy_change_for_active_connection", "envoy_ate_egress_policy_change_for_active_connection":
			stats.EgressPolicyChangeForActiveConnection += int(val)
		}
	}
	return stats
}

type agentGatewayAtenetDataplane struct{}

func (agentGatewayAtenetDataplane) NewParkingObserver(context.Context) (ParkingObserver, error) {
	return agentGatewayParkingObserver{}, nil
}

func (agentGatewayAtenetDataplane) IsRetryableParkingBudgetExhaustion(status int, body string) bool {
	return status == http.StatusServiceUnavailable && strings.Contains(body, "no worker has room for the actor")
}

func (agentGatewayAtenetDataplane) ParkingBudgetStatus() int { return http.StatusServiceUnavailable }

func (agentGatewayAtenetDataplane) IsEgressPolicyDenied(status int, body string) bool {
	return isEgressPolicyDenied(status, body)
}

func (agentGatewayAtenetDataplane) InjectsExchangedTokens() bool { return false }

func (agentGatewayAtenetDataplane) PlatformMetricPrefixes(prefixes []string) []string {
	filtered := make([]string, 0, len(prefixes))
	for _, prefix := range prefixes {
		if prefix != "atenet_router_route_duration" {
			filtered = append(filtered, prefix)
		}
	}
	return filtered
}

func (agentGatewayAtenetDataplane) RouteDurationSeen(ctx context.Context, _ string) (bool, error) {
	scrape, err := ScrapeAgentGatewayRouterMetrics(ctx)
	if err != nil {
		return false, err
	}
	return len(MissingPlatformMetrics(scrape, []string{"agentgateway_atenet_router_route_duration_seconds"})) == 0, nil
}

// AgentGateway egress does not run the ext-proc container and does not push metrics to the OTLP collector.
func (agentGatewayAtenetDataplane) EgressCollectorTelemetrySeen(_ string) bool {
	return true
}

func (agentGatewayAtenetDataplane) ScrapeMetrics(ctx context.Context) (string, error) {
	return ScrapeAgentGatewayRouterMetrics(ctx)
}

func (agentGatewayAtenetDataplane) EgressConnectStats(_, _ string) EgressConnectStats {
	return EgressConnectStats{Connections: -1, Requests: -1}
}

func (agentGatewayAtenetDataplane) EgressRequestStats(_, _ string) EgressRequestStats {
	return EgressRequestStats{
		MitmExtProcCalls:                      -1,
		EgressPolicyHits:                      -1,
		EgressPolicyMisses:                    -1,
		EgressPolicyAllowed:                   -1,
		EgressPolicyRejected:                  -1,
		EgressPolicyChangeForActiveConnection: -1,
	}
}

// AgentGateway resolves every request through its own routing and has no
// ingress-cache filter.
func (agentGatewayAtenetDataplane) SupportsIngressCache() bool { return false }

type agentGatewayParkingObserver struct{}

func (agentGatewayParkingObserver) WaitForCount(ctx context.Context, cond func(int) bool) (int, error) {
	deadline := time.Now().Add(4 * time.Second)
	var last int
	for time.Now().Before(deadline) {
		active, err := agentGatewayParkingCount(ctx)
		if err == nil {
			last = active
			if cond(active) {
				return active, nil
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	return last, fmt.Errorf("timed out waiting for the parking gauge to satisfy the condition")
}

func (agentGatewayParkingObserver) Close() {}

func agentGatewayParkingCount(ctx context.Context) (int, error) {
	scrape, err := ScrapeAgentGatewayRouterMetrics(ctx)
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(scrape, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || !strings.HasPrefix(fields[0], "agentgateway_substrate_request_parking_active") {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, err
		}
		return int(value), nil
	}
	return 0, fmt.Errorf("AgentGateway parking gauge not found")
}
