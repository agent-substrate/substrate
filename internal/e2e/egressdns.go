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
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const dnsEgressPolicyFlag = "--dns-egress-policy="

// DNSEgress returns the --dns-egress-policy mode the install under test gives
// its workers, and whether it sets --doh-to-pep, read from the controller's
// arguments.
func DNSEgress(ctx context.Context) (mode string, dohToPEP bool, err error) {
	name := ResourceName("ate-controller")
	deployment, err := GetClients().K8s.AppsV1().Deployments(SystemNamespace()).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", false, fmt.Errorf("getting Deployment %s: %w", name, err)
	}
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if mode, dohToPEP = parseDNSEgressArgs(container.Args); mode != "" {
			return mode, dohToPEP, nil
		}
	}
	return "", false, fmt.Errorf("no %s argument on Deployment %s", dnsEgressPolicyFlag, name)
}

func parseDNSEgressArgs(args []string) (mode string, dohToPEP bool) {
	for _, arg := range args {
		if m, ok := strings.CutPrefix(arg, dnsEgressPolicyFlag); ok {
			mode = m
		}
		if arg == "--doh-to-pep" || arg == "--doh-to-pep=true" {
			dohToPEP = true
		}
	}
	return mode, dohToPEP
}

var dnsLookupStageConfig = regexp.MustCompile(`value: '(\{"stage":"lookup"[^']*\})'`)

// EgressDNSCacheTTL returns how long the egress gateway answers an actor's DNS
// queries from its stored policy without asking ext_proc, read from the
// gateway's Envoy configuration. Zero means every query asks ext_proc.
func EgressDNSCacheTTL(ctx context.Context) (time.Duration, error) {
	name := ResourceName("atenet-egress")
	configMap, err := GetClients().K8s.CoreV1().ConfigMaps(SystemNamespace()).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return 0, fmt.Errorf("getting ConfigMap %s: %w", name, err)
	}
	return parseEgressDNSCacheTTL(configMap.Data["envoy.yaml"])
}

func parseEgressDNSCacheTTL(envoyConfig string) (time.Duration, error) {
	match := dnsLookupStageConfig.FindStringSubmatch(envoyConfig)
	if match == nil {
		return 0, fmt.Errorf("the egress Envoy configuration has no DNS lookup stage")
	}
	var config struct {
		CacheTTL string `json:"cache_ttl"`
	}
	if err := json.Unmarshal([]byte(match[1]), &config); err != nil {
		return 0, fmt.Errorf("parsing the DNS lookup stage's configuration %s: %w", match[1], err)
	}
	ttl, err := time.ParseDuration(config.CacheTTL)
	if err != nil {
		return 0, fmt.Errorf("parsing the DNS lookup stage's cache_ttl %q: %w", config.CacheTTL, err)
	}
	return ttl, nil
}

// EgressDNSStats holds how the egress gateway's Envoy handled actor DNS
// queries (GET /dns-query), summed over its pods and worker threads.
type EgressDNSStats struct {
	// CacheHits counts queries decided from a fresh stored policy, without
	// ext_proc. CacheMisses counts those that went on to ext_proc because
	// the entry was missing or stale. Neither counts with the cache disabled.
	CacheHits   int
	CacheMisses int
	// Allowed counts queries forwarded upstream, Blocked those answered
	// NXDOMAIN, ServFail those whose upstream lookup failed.
	Allowed  int
	Blocked  int
	ServFail int
	// IdentityExtProcCalls counts ext_proc calls on the listener actors
	// connect to: one per CONNECT and one per DNS query that was not a hit.
	IdentityExtProcCalls int
}

// Sub returns the change from before to s.
func (s EgressDNSStats) Sub(before EgressDNSStats) EgressDNSStats {
	return EgressDNSStats{
		CacheHits:            s.CacheHits - before.CacheHits,
		CacheMisses:          s.CacheMisses - before.CacheMisses,
		Allowed:              s.Allowed - before.Allowed,
		Blocked:              s.Blocked - before.Blocked,
		ServFail:             s.ServFail - before.ServFail,
		IdentityExtProcCalls: s.IdentityExtProcCalls - before.IdentityExtProcCalls,
	}
}

// ParseEgressDNSStats reads the DNS counters from a scrape of the egress
// gateway's Envoy (ScrapeEgressEnvoyMetrics).
func ParseEgressDNSStats(scrape string) EgressDNSStats {
	var stats EgressDNSStats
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
		name := strings.TrimSuffix(metricNameFromLine(line), "_total")
		name = strings.TrimPrefix(name, "envoy_")
		name = strings.TrimPrefix(name, "dynamicmodulescustom_")
		switch name {
		case "ate_egress_dns_cache_hit":
			stats.CacheHits += int(val)
		case "ate_egress_dns_cache_miss":
			stats.CacheMisses += int(val)
		case "ate_egress_dns_allowed":
			stats.Allowed += int(val)
		case "ate_egress_dns_blocked":
			stats.Blocked += int(val)
		case "ate_egress_dns_servfail":
			stats.ServFail += int(val)
		case "http_ext_proc_egress_identity_streams_started":
			stats.IdentityExtProcCalls += int(val)
		}
	}
	return stats
}
