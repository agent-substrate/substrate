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
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/portforward"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	collectorNamespace = "otel-system"
	collectorService   = "opentelemetry-collector"
	collectorPromPort  = 8889
	// AgentGateway exposes native Prometheus metrics; it does not export these
	// instruments through the OTLP collector.
	agentGatewayRouterStatsPort = 15020
	// Envoy exposes its Prometheus stats on the admin listener.
	egressEnvoyAdminPort = 15000
	// routerEnvoyMetricsPort is the atenet-router's envoy-metrics port.
	routerEnvoyMetricsPort = 9902
)

// PlatformMetricPrefixes are the Prometheus metric-name prefixes (OTLP dots
// mapped to underscores) the substrate platform must emit. The Collector's
// prometheus exporter appends unit and type suffixes (e.g. _seconds_bucket,
// _bytes_count), so matching is by prefix. This slice grows as each metric
// slice lands and as more components are wired to push to the collector.
var PlatformMetricPrefixes = []string{
	"db_client_connection_count",
	"db_client_connection_max",
	"db_client_connection_wait_time",
	"db_client_connection_pending_requests",
	"ate_workerpool_workers",
	"ate_workerpool_desired_workers",
	"ate_workerpool_ready_workers",
	"ate_worker_cpu_capacity",
	"ate_worker_cpu_allocated",
	"ate_worker_memory_capacity",
	"ate_worker_memory_allocated",
	"ate_worker_actor_capacity",
	"ate_worker_actor_allocated",
	"ate_actor_crashes",
	"ate_actor_lifecycle_operation_duration",
	"ate_scheduler_assignment_duration",
	"ate_actor_restore_duration",
	"ate_actor_checkpoint_duration",
	"atelet_snapshot_size",
	"atelet_snapshot_upload_overdue_actors",
	"atelet_snapshot_undurable_age_max",
	"atenet_router_route_duration",
	"ate_filecache_size",
}

// ScrapeAgentGatewayRouterMetrics reads the AgentGateway router's native
// Prometheus stats endpoint. AgentGateway instruments are not OTLP exports.
func ScrapeAgentGatewayRouterMetrics(ctx context.Context) (string, error) {
	config, err := ateclient.LoadKubeConfig(KubeConfig, KubeContext)
	if err != nil {
		return "", fmt.Errorf("loading kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return "", fmt.Errorf("creating k8s client: %w", err)
	}
	localPort, stop, err := portforward.ServicePortForward(ctx, config, clientset, SystemNamespace(), ResourceName("atenet-router"), agentGatewayRouterStatsPort)
	if err != nil {
		return "", err
	}
	defer stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/metrics", localPort), nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("scraping AgentGateway metrics: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("reading AgentGateway metrics: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("AgentGateway metrics returned %d: %s", resp.StatusCode, body)
	}
	return string(body), nil
}

// ScrapeCollectorMetrics port-forwards the kind stack's OTel Collector and reads
// its Prometheus exporter surface, returning the raw exposition text.
func ScrapeCollectorMetrics(ctx context.Context) (string, error) {
	config, err := ateclient.LoadKubeConfig(KubeConfig, KubeContext)
	if err != nil {
		return "", fmt.Errorf("loading kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return "", fmt.Errorf("creating k8s client: %w", err)
	}

	localPort, stop, err := portforward.ServicePortForward(ctx, config, clientset, collectorNamespace, collectorService, collectorPromPort)
	if err != nil {
		return "", err
	}
	defer stop()

	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", localPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("scraping collector metrics: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("reading collector metrics: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("collector metrics returned %d: %s", resp.StatusCode, body)
	}
	return string(body), nil
}

// MissingPlatformMetrics returns the prefixes with no matching series in the
// Prometheus exposition text. A metric matches when its name equals a prefix or
// begins with prefix+"_"; the underscore boundary stops "ate_actor_restore" from
// matching an unrelated "ate_actor_restored".
func MissingPlatformMetrics(scrape string, prefixes []string) []string {
	present := make(map[string]bool, len(prefixes))
	for _, line := range strings.Split(scrape, "\n") {
		name := metricNameFromLine(line)
		if name == "" {
			continue
		}
		for _, p := range prefixes {
			if name == p || strings.HasPrefix(name, p+"_") {
				present[p] = true
			}
		}
	}
	var missing []string
	for _, p := range prefixes {
		if !present[p] {
			missing = append(missing, p)
		}
	}
	return missing
}

// Port-forward each ready atenet-egress pod's Envoy admin port and read its
// stats/prometheus endpoint, returning the concatenated Prometheus exposition text.
func ScrapeEgressEnvoyMetrics(ctx context.Context) (string, error) {
	config, err := ateclient.LoadKubeConfig(KubeConfig, KubeContext)
	if err != nil {
		return "", fmt.Errorf("loading kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return "", fmt.Errorf("creating k8s client: %w", err)
	}

	ns := SystemNamespace()
	pods, err := clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: "app=atenet-egress",
	})
	if err != nil {
		return "", fmt.Errorf("listing atenet-egress pods: %w", err)
	}

	var b strings.Builder
	ready := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !portforward.IsPodReady(pod) {
			continue
		}
		ready++
		body, err := scrapeEgressEnvoyPod(ctx, config, clientset, ns, pod.Name)
		if err != nil {
			return "", err
		}
		b.WriteString(body)
	}
	if ready == 0 {
		return "", fmt.Errorf("no ready atenet-egress pods in %s", ns)
	}
	return b.String(), nil
}

func scrapeEgressEnvoyPod(ctx context.Context, config *rest.Config, clientset kubernetes.Interface, namespace, podName string) (string, error) {
	localPort, stop, err := portforward.PodPortForward(ctx, config, clientset, namespace, podName, egressEnvoyAdminPort)
	if err != nil {
		return "", err
	}
	defer stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/stats/prometheus", localPort), nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("scraping egress Envoy metrics on %s: %w", podName, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("reading egress Envoy metrics on %s: %w", podName, err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("egress Envoy metrics on %s returned %d: %s", podName, resp.StatusCode, body)
	}
	return string(body), nil
}

// ScrapeRouterEnvoyMetrics port-forwards each ready atenet-router pod's Envoy
// metrics port (9902) and reads its /stats/prometheus endpoint, returning the
// concatenated Prometheus exposition text.
func ScrapeRouterEnvoyMetrics(ctx context.Context) (string, error) {
	config, err := ateclient.LoadKubeConfig(KubeConfig, KubeContext)
	if err != nil {
		return "", fmt.Errorf("loading kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return "", fmt.Errorf("creating k8s client: %w", err)
	}

	ns := SystemNamespace()
	pods, err := clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: "app=atenet-router",
	})
	if err != nil {
		return "", fmt.Errorf("listing atenet-router pods: %w", err)
	}

	var b strings.Builder
	ready := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !portforward.IsPodReady(pod) {
			continue
		}
		ready++
		body, err := scrapeRouterEnvoyPod(ctx, config, clientset, ns, pod.Name)
		if err != nil {
			return "", err
		}
		b.WriteString(body)
	}
	if ready == 0 {
		return "", fmt.Errorf("no ready atenet-router pods in %s", ns)
	}
	return b.String(), nil
}

func scrapeRouterEnvoyPod(ctx context.Context, config *rest.Config, clientset kubernetes.Interface, namespace, podName string) (string, error) {
	localPort, stop, err := portforward.PodPortForward(ctx, config, clientset, namespace, podName, routerEnvoyMetricsPort)
	if err != nil {
		return "", err
	}
	defer stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/stats/prometheus", localPort), nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("scraping router Envoy metrics on %s: %w", podName, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("reading router Envoy metrics on %s: %w", podName, err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("router Envoy metrics on %s returned %d: %s", podName, resp.StatusCode, body)
	}
	return string(body), nil
}

// RouterCacheCounterValue sums the value of a named counter metric from the
// router Prometheus scrape (e.g. "ate_ingress_cache_hit").
func RouterCacheCounterValue(scrape, metricSuffix string) float64 {
	var total float64
	for _, line := range strings.Split(scrape, "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		name := metricNameFromLine(line)
		if strings.HasSuffix(name, metricSuffix) {
			fields := strings.Fields(line)
			if len(fields) > 0 {
				v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
				if err == nil {
					total += v
				}
			}
		}
	}
	return total
}

// LifecycleEventMetric is the count connector's view of the actor lifecycle
// events. Reading it rather than a log store keeps this check on the metrics
// harness: kind has no place to query log records.
const LifecycleEventMetric = "substrate_actor_state_changes"

// LifecycleEventSeries returns each lifecycle series the collector holds, keyed
// by ate.actor.state and then by the series' full name and labels. The counter
// is cumulative and the collector outlives any one test, so compare two reads
// rather than asserting a state is merely present: a stale count from an
// earlier run would pass a presence check even with the exporter turned off.
//
// Series are kept apart, one per emitting instance, otherwise a series the
// exporter expired looks like the count went down.
func LifecycleEventSeries(scrape string) map[string]map[string]float64 {
	series := map[string]map[string]float64{}
	for _, line := range strings.Split(scrape, "\n") {
		name := metricNameFromLine(line)
		if name != LifecycleEventMetric && !strings.HasPrefix(name, LifecycleEventMetric+"_") {
			continue
		}
		state := promLabelValue(line, "ate_actor_state")
		if state == "" {
			continue
		}
		line = strings.TrimSpace(line)
		i := strings.LastIndexAny(line, " \t")
		if i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			continue
		}
		if series[state] == nil {
			series[state] = map[string]float64{}
		}
		series[state][strings.TrimSpace(line[:i])] = v
	}
	return series
}

// StatesNotAdvanced returns the states with no series that appeared or changed
// between the two reads. An empty result means every state was emitted during
// the window.
//
// A drop counts, since deltatocumulative only restarts a stale stream on a new
// count. A series that vanished does not, the exporter expires idle series.
func StatesNotAdvanced(before, after map[string]map[string]float64, states []string) []string {
	var stale []string
	for _, s := range states {
		advanced := false
		for key, v := range after[s] {
			if old, ok := before[s][key]; !ok || v != old {
				advanced = true
				break
			}
		}
		if !advanced {
			stale = append(stale, s)
		}
	}
	return stale
}

// CollectorHasService reports whether any named service has pushed telemetry to
// the collector. Its prometheus exporter maps each pushed resource's service.name
// onto the job label, so a service that has exported at least one data point
// shows up there. Note the exporter never emits a service_name label, and a
// resource whose instruments have recorded nothing yet produces no series at all.
func CollectorHasService(scrape string, services ...string) bool {
	for _, svc := range services {
		if strings.Contains(scrape, `job="`+svc+`"`) {
			return true
		}
	}
	return false
}

// TargetInfoLabel returns one resource attribute of a service, or "" when it is
// absent. The Prometheus exporter keeps resource attributes off the series and
// publishes them once per resource in target_info, keyed by job.
func TargetInfoLabel(scrape, service, label string) string {
	for _, line := range strings.Split(scrape, "\n") {
		if metricNameFromLine(line) != "target_info" || !strings.Contains(line, `job="`+service+`"`) {
			continue
		}
		if v := promLabelValue(line, label); v != "" {
			return v
		}
	}
	return ""
}

// promLabelValue reads one label off an exposition line.
func promLabelValue(line, label string) string {
	key := label + `="`
	i := strings.Index(line, key)
	if i < 0 {
		return ""
	}
	rest := line[i+len(key):]
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		return ""
	}
	return rest[:end]
}

// metricNameFromLine extracts the metric name from one exposition line, handling
// the "# HELP name ...", "# TYPE name type", and "name{labels} value" forms.
// It returns "" for blank lines and other comments.
func metricNameFromLine(line string) string {
	line = strings.TrimSpace(line)
	if line == "" {
		return ""
	}
	if strings.HasPrefix(line, "#") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && (fields[1] == "HELP" || fields[1] == "TYPE") {
			return fields[2]
		}
		return ""
	}
	if i := strings.IndexAny(line, "{ \t"); i >= 0 {
		return line[:i]
	}
	return line
}
