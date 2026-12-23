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

// Package metrics is an e2e suite that drives an actor lifecycle and then asserts
// the platform metrics in e2e.PlatformMetricPrefixes reach the kind stack's OTel
// Collector. It closes the "silent regression" gap: a renamed or dropped
// instrument fails here rather than surfacing as an empty dashboard. The prefix
// set grows as each metric slice lands. Requires the substrate counter demo for
// the sandbox class under test to be installed (see e2e.SubstrateCounterFixture).
package metrics

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const metricsAtespace = "ate-metrics-e2e"

func TestPlatformMetricsEmitted(t *testing.T) {
	ctx := context.Background()
	clients := e2e.GetClients()
	tmpl := e2e.SubstrateCounterFixture()
	actorID := fmt.Sprintf("metrics-probe-%d", time.Now().UnixNano())

	// The lifecycle event counters are cumulative and the collector outlives this
	// test, so take a baseline before driving anything. Asserting the states are
	// merely present would pass on a previous run's counts, even with the
	// exporter switched off.
	baselineScrape, err := e2e.ScrapeCollectorMetrics(ctx)
	if err != nil {
		t.Fatalf("ScrapeCollectorMetrics for the lifecycle baseline: %v", err)
	}
	lifecycleBaseline := e2e.LifecycleEventSeries(baselineScrape)

	// CreateActor requires the atespace to exist first; ignore AlreadyExists.
	_, _ = clients.SubstrateAPI.CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: metricsAtespace}},
	})

	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: metricsAtespace, Name: actorID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: tmpl.Atespace, Name: tmpl.Name},
	}}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID}})
		_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID}})
	})

	// Resume so the pool has an assigned worker, which the ateapi worker-count
	// observable reports. Later metric slices extend e2e.PlatformMetricPrefixes;
	// they add the drive steps their instruments need.
	resume(t, ctx, clients, actorID)

	// Drive request through the router so the dataplane emits atenet_router_route_duration.
	rClient, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rClient.Close()
	resp, err := rClient.Get(ctx, resources.ActorRef{Atespace: metricsAtespace, Name: actorID}, "/")
	if err != nil {
		t.Fatalf("rClient.Get: %v", err)
	}
	_ = resp.Body.Close()

	// The first resume restored the template's golden snapshot; the actor has
	// none of its own yet. Suspend writes one, and the second resume reads it
	// back, so the checkpoint histogram gets a datapoint and the restore
	// histogram covers both the golden and the latest kind.
	suspend(t, ctx, clients, actorID)
	resume(t, ctx, clients, actorID)

	// Trigger an actor crash to verify ate_actor_crashes counter emission. Last,
	// because it deletes the worker pod.
	triggerActorCrash(t, ctx, clients, actorID)

	// The actor lifecycle events the steps above must have produced. The crash
	// is the one state only ateapi can report, so it is what proves the events
	// carry more than the worker plane could.
	wantStates := []string{
		ateattr.ActorStateResuming,
		ateattr.ActorStateRunning,
		ateattr.ActorStateSuspended,
		ateattr.ActorStateCrashed,
	}

	deadline := time.Now().Add(2 * time.Minute)
	dataplane := e2e.CurrentAtenetDataplane()
	prefixes := dataplane.PlatformMetricPrefixes(e2e.PlatformMetricPrefixes)
	var missing []string
	var workerSeen, controllerSeen, egressSeen, routeDurationSeen, lifecycleSeen bool
	var missingStates []string
	var lastLabelErr error
	for time.Now().Before(deadline) {
		scrape, err := e2e.ScrapeCollectorMetrics(ctx)
		if err != nil {
			t.Fatalf("ScrapeCollectorMetrics: %v", err)
		}
		missing = e2e.MissingPlatformMetrics(scrape, prefixes)
		routeDurationSeen, err = dataplane.RouteDurationSeen(ctx, scrape)
		if err != nil {
			t.Fatalf("checking route-duration metric: %v", err)
		}
		missingStates = e2e.StatesNotAdvanced(lifecycleBaseline, e2e.LifecycleEventSeries(scrape), wantStates)
		lifecycleSeen = len(missingStates) == 0
		workerSeen = e2e.CollectorHasService(scrape, "ateworker-gvisor", "ateworker-microvm")
		egressSeen = dataplane.EgressCollectorTelemetrySeen(scrape)
		// atecontroller bridges controller-runtime's Prometheus registry onto its OTLP
		// reader, so the reconcile families are what prove the bridge, not just that
		// some series arrived. Substring, not prefix: the collector's Prometheus
		// exporter may re-suffix a name that already ends in _total.
		controllerSeen = e2e.CollectorHasService(scrape, "atecontroller") &&
			strings.Contains(scrape, "controller_runtime_")

		if len(missing) == 0 && workerSeen && controllerSeen && egressSeen && routeDurationSeen && lifecycleSeen {
			var errs []string

			// Verify ate_workerpool_desired_workers carries required namespaced attributes.
			foundDesiredLine := false
			for _, line := range strings.Split(scrape, "\n") {
				if strings.HasPrefix(line, "ate_workerpool_desired_workers") {
					foundDesiredLine = true
					nsVal := extractLabelValue(line, "ate_workerpool_namespace")
					poolVal := extractLabelValue(line, "ate_workerpool_name")
					var lineErrs []string
					if nsVal == "" {
						lineErrs = append(lineErrs, "ate_workerpool_namespace label is missing or empty")
					}
					if poolVal == "" {
						lineErrs = append(lineErrs, "ate_workerpool_name label is missing or empty")
					}
					if len(lineErrs) > 0 {
						errs = append(errs, fmt.Sprintf("ate_workerpool_desired_workers validation failed on line %q: %s (Extracted labels: ate_workerpool_namespace=%q, ate_workerpool_name=%q)",
							line, strings.Join(lineErrs, "; "), nsVal, poolVal))
					}
				}
			}
			if !foundDesiredLine {
				errs = append(errs, "ate_workerpool_desired_workers validation failed: metric line not found in collector scrape text (no time series emitted by atecontroller callback)")
			}

			// Verify ate_workerpool_ready_workers carries required namespaced attributes.
			foundReadyLine := false
			for _, line := range strings.Split(scrape, "\n") {
				if strings.HasPrefix(line, "ate_workerpool_ready_workers") {
					foundReadyLine = true
					nsVal := extractLabelValue(line, "ate_workerpool_namespace")
					poolVal := extractLabelValue(line, "ate_workerpool_name")
					var lineErrs []string
					if nsVal == "" {
						lineErrs = append(lineErrs, "ate_workerpool_namespace label is missing or empty")
					}
					if poolVal == "" {
						lineErrs = append(lineErrs, "ate_workerpool_name label is missing or empty")
					}
					if len(lineErrs) > 0 {
						errs = append(errs, fmt.Sprintf("ate_workerpool_ready_workers validation failed on line %q: %s (Extracted labels: ate_workerpool_namespace=%q, ate_workerpool_name=%q)",
							line, strings.Join(lineErrs, "; "), nsVal, poolVal))
					}
				}
			}
			if !foundReadyLine {
				errs = append(errs, "ate_workerpool_ready_workers validation failed: metric line not found in collector scrape text (no time series emitted by atecontroller callback)")
			}

			// Verify ate_actor_crashes metric carries valid, non-empty low-cardinality labels for all attributes.
			foundCrashLine := false
			for _, line := range strings.Split(scrape, "\n") {
				if strings.HasPrefix(line, "ate_actor_crashes") {
					foundCrashLine = true
					opVal := extractLabelValue(line, "ate_actor_operation_name")
					tmplAtespaceVal := extractLabelValue(line, "ate_template_atespace")
					tmplNameVal := extractLabelValue(line, "ate_template_name")
					workerPoolNSVal := extractLabelValue(line, "ate_workerpool_namespace")
					workerPoolVal := extractLabelValue(line, "ate_workerpool_name")
					sandboxVal := extractLabelValue(line, "ate_sandbox_class")

					var crashErrs []string
					if opVal == "" {
						crashErrs = append(crashErrs, "ate_actor_operation_name label is missing or empty")
					} else if ateattr.NormalizeOperationName(opVal) != opVal {
						crashErrs = append(crashErrs, fmt.Sprintf("ate_actor_operation_name %q is invalid (must be one of {create, resume, suspend, delete, revert, unknown})", opVal))
					}

					if tmplAtespaceVal == "" {
						crashErrs = append(crashErrs, "ate_template_atespace label is missing or empty")
					}
					if tmplNameVal == "" {
						crashErrs = append(crashErrs, "ate_template_name label is missing or empty")
					}
					// The pool keys identify one WorkerPool together: the name on
					// its own merges same-named pools from different namespaces.
					// The suite crashes an assigned actor, so both are expected.
					if workerPoolNSVal == "" {
						crashErrs = append(crashErrs, "ate_workerpool_namespace label is missing or empty")
					}
					if workerPoolVal == "" {
						crashErrs = append(crashErrs, "ate_workerpool_name label is missing or empty")
					}
					if sandboxVal == "" {
						crashErrs = append(crashErrs, "ate_sandbox_class label is missing or empty")
					}

					if len(crashErrs) > 0 {
						errs = append(errs, fmt.Sprintf("ate_actor_crashes line %q failed label validation:\n  - %s\n  (Extracted labels: op=%q, tmplAtespace=%q, tmplName=%q, workerPoolNS=%q, workerPool=%q, sandboxClass=%q)",
							line, strings.Join(crashErrs, "\n  - "), opVal, tmplAtespaceVal, tmplNameVal, workerPoolNSVal, workerPoolVal, sandboxVal))
					}
				}
			}
			if !foundCrashLine {
				errs = append(errs, "ate_actor_crashes metric line not found in collector scrape output")
			}

			if err := validateActorCount(scrape, tmpl.Atespace, tmpl.Name); err != nil {
				errs = append(errs, err.Error())
			}

			if err := validateSnapshotPhaseLabels(scrape); err != nil {
				errs = append(errs, err.Error())
			}

			if err := validateNodeAttribution(scrape); err != nil {
				errs = append(errs, err.Error())
			}

			if err := validateEgressServiceAttribution(scrape); err != nil {
				errs = append(errs, err.Error())
			}

			if len(errs) == 0 {
				return
			}

			lastLabelErr = fmt.Errorf("platform metrics label validation failed:\n  - %s", strings.Join(errs, "\n  - "))
			time.Sleep(2 * time.Second)
			continue
		}

		time.Sleep(3 * time.Second)
	}

	if lastLabelErr != nil {
		t.Fatalf("platform telemetry validation failed: missing metrics %v, missing lifecycle states %v, worker pushed=%v, atecontroller pushed=%v, atenet-egress pushed=%v, error detail: %v",
			missing, missingStates, workerSeen, controllerSeen, egressSeen, lastLabelErr)
	}
	t.Fatalf("platform telemetry validation failed: collector missing metrics %v, missing lifecycle states %v, AgentGateway route duration seen=%v, worker pushed=%v, atecontroller pushed=%v, atenet-egress pushed=%v",
		missing, missingStates, routeDurationSeen, workerSeen, controllerSeen, egressSeen)
}

func triggerActorCrash(t *testing.T, ctx context.Context, clients *e2e.Clients, actorID string) {
	t.Helper()

	// Get running actor to find its assigned worker pod.
	actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID},
	})
	if err != nil {
		t.Fatalf("GetActor failed: %v", err)
	}

	// Delete the assigned worker pod directly.
	// The WorkerPoolSyncer will detect the pod is gone, crash the actor via syncer.go,
	// and emit the ate_actor_crashes counter.
	if ass := actor.GetStatus().GetWorkerAssignment(); ass != nil && ass.GetWorkerPod() != "" {
		podName := ass.GetWorkerPod()
		podNS := ass.GetWorkerNamespace()
		if err := clients.K8s.CoreV1().Pods(podNS).Delete(ctx, podName, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("Delete worker pod failed: %v", err)
		}
	} else {
		t.Fatalf("Actor %s has no assigned worker pod to delete", actorID)
	}

	waitForStatus(t, ctx, clients, actorID, ateapi.ActorState_ACTOR_STATE_CRASHED)
}

func resume(t *testing.T, ctx context.Context, clients *e2e.Clients, actorID string) {
	t.Helper()
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID},
	}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	waitForStatus(t, ctx, clients, actorID, ateapi.ActorState_ACTOR_STATE_RUNNING)
}

// validateSnapshotPhaseLabels guards atelet's cold-start histograms against a
// silent regression the prefix check cannot see: kind and sandbox class are
// derived from the snapshot manifest and omitted when they cannot be resolved,
// so a broken derivation would keep emitting the metric with the labels that
// make it useful missing.
func validateSnapshotPhaseLabels(scrape string) error {
	for _, m := range []string{"ate_actor_restore_duration_seconds_count", "ate_actor_checkpoint_duration_seconds_count"} {
		var labelled bool
		for _, line := range strings.Split(scrape, "\n") {
			if !strings.HasPrefix(line, m) {
				continue
			}
			phase := extractLabelValue(line, "ate_snapshot_phase")
			kind := extractLabelValue(line, "ate_snapshot_kind")
			fidelity := extractLabelValue(line, "ate_snapshot_fidelity")
			class := extractLabelValue(line, "ate_sandbox_class")
			if phase == "" {
				return fmt.Errorf("%s line is missing ate_snapshot_phase: %q", m, line)
			}
			if kind != "" && fidelity != "" && class != "" {
				labelled = true
			}
		}
		if !labelled {
			return fmt.Errorf("no %s line carried all of ate_snapshot_kind, ate_snapshot_fidelity and ate_sandbox_class", m)
		}
	}
	return nil
}

// validateNodeAttribution guards k8s.node.name on the node-scoped resources.
// atelet takes it from the Downward API in its DaemonSet, worker from the worker
// pod ate-controller builds. No deployed collector runs k8sattributes, so an
// unexpanded or dropped attribute has nothing downstream to restore it.
func validateNodeAttribution(scrape string) error {
	var checked int
	for _, svc := range []string{"atelet", "ateworker-gvisor", "ateworker-microvm"} {
		if !e2e.CollectorHasService(scrape, svc) {
			continue
		}
		checked++
		if node := e2e.TargetInfoLabel(scrape, svc, "k8s_node_name"); node == "" {
			return fmt.Errorf("%s published telemetry with no k8s_node_name on its target_info; OTEL_RESOURCE_ATTRIBUTES lost k8s.node.name or its $(NODE_NAME) did not expand", svc)
		}
	}
	// Only one worker runtime runs per cluster, so the set is checked as it is
	// found; zero of them means the assertion above proved nothing.
	if checked == 0 {
		return fmt.Errorf("no node-scoped service reached the collector, so k8s_node_name went unchecked")
	}
	return nil
}

// validateEgressServiceAttribution verifies that atenet-egress pods never
// report under job="atenet-router" (nor emit ate_direction="egress" under
// job="atenet-router").
func validateEgressServiceAttribution(scrape string) error {
	for _, line := range strings.Split(scrape, "\n") {
		if !strings.Contains(line, `job="atenet-router"`) {
			continue
		}
		if pod := extractLabelValue(line, "k8s_pod_name"); strings.HasPrefix(pod, "atenet-egress") {
			return fmt.Errorf("atenet-egress pod %q exported telemetry as job=\"atenet-router\": %q", pod, line)
		}
		if extractLabelValue(line, "ate_direction") == "egress" {
			return fmt.Errorf("egress metric exported as job=\"atenet-router\": %q", line)
		}
	}
	return nil
}

func suspend(t *testing.T, ctx context.Context, clients *e2e.Clients, actorID string) {
	t.Helper()
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID},
	}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	waitForStatus(t, ctx, clients, actorID, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
}

func waitForStatus(t *testing.T, ctx context.Context, clients *e2e.Clients, actorID string, want ateapi.ActorState) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: metricsAtespace, Name: actorID},
		})
		if err == nil && resp.GetStatus().GetState() == want {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("actor %q never reached %v", actorID, want)
}

func extractLabelValue(line, labelName string) string {
	key := labelName + `="`
	idx := strings.Index(line, key)
	if idx == -1 {
		return ""
	}
	start := idx + len(key)
	end := strings.IndexByte(line[start:], '"')
	if end == -1 {
		return ""
	}
	return line[start : start+end]
}

// validateActorCount checks that the leader reports ate.actor.count with a
// known state on every series, that the fixture template the test created
// an actor in has a series for every state, and that the counts are ready.
func validateActorCount(scrape, templateAtespace, templateName string) error {
	valid := map[string]bool{
		ateattr.ActorStateResuming: true, ateattr.ActorStateRunning: true, ateattr.ActorStateSuspending: true,
		ateattr.ActorStateSuspended: true, ateattr.ActorStateCrashed: true, ateattr.ActorStateDeleting: true,
		ateattr.ActorStateReverting: true,
	}
	var errs []string
	fixtureStates := map[string]bool{}
	ready := false
	for _, line := range strings.Split(scrape, "\n") {
		switch {
		case strings.HasPrefix(line, "ate_actor_count{"):
			state := extractLabelValue(line, "ate_actor_state")
			if !valid[state] {
				errs = append(errs, fmt.Sprintf("ate_actor_count line %q has state %q", line, state))
			}
			if extractLabelValue(line, "ate_template_atespace") == templateAtespace && extractLabelValue(line, "ate_template_name") == templateName {
				fixtureStates[state] = true
			}
		case strings.HasPrefix(line, "ate_actor_counting_ready"):
			fields := strings.Fields(line)
			ready = ready || fields[len(fields)-1] == "1"
		}
	}
	if len(fixtureStates) != len(valid) {
		errs = append(errs, fmt.Sprintf("ate_actor_count reports states %v for the fixture template %s/%s, want all %d", fixtureStates, templateAtespace, templateName, len(valid)))
	}
	if !ready {
		errs = append(errs, "ate_actor_counting_ready is not 1")
	}
	if len(errs) > 0 {
		return fmt.Errorf("ate.actor.count validation failed:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}
