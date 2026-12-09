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
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"go.ate.dev/substrate/internal/portforward"
)

// MultiNodeRequiredEnv makes multi-node tests fail, rather than skip, on a
// cluster with fewer than two eligible worker nodes. A multi-node e2e lane
// sets it so a misconfigured cluster cannot pass by skipping every multi-node
// check.
const MultiNodeRequiredEnv = "E2E_REQUIRE_MULTI_NODE"

// MultiNodeRequired reports whether the lane requires at least two eligible
// worker nodes.
func MultiNodeRequired() bool { return os.Getenv(MultiNodeRequiredEnv) == "true" }

// RequireMultiNode returns at least two eligible, same-architecture worker
// node names for the sandbox class under test. It skips t on clusters with
// fewer than two such nodes, or fails when MultiNodeRequired is true. It
// inspects a worker pod from SubstrateCounterFixture() to infer scheduling
// constraints, so that fixture must be deployed.
func RequireMultiNode(t testing.TB, ctx context.Context) []string {
	t.Helper()
	clients := GetClients()

	ds, err := clients.K8s.AppsV1().DaemonSets(SystemNamespace()).Get(ctx, ResourceName("atelet"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting atelet DaemonSet: %v", err)
	}
	ateletSelector := metav1.FormatLabelSelector(ds.Spec.Selector)
	ateletPods, err := clients.K8s.CoreV1().Pods(SystemNamespace()).List(ctx, metav1.ListOptions{
		LabelSelector: ateletSelector,
	})
	if err != nil {
		t.Fatalf("listing atelet pods: %v", err)
	}
	readyAtelet := map[string]bool{}
	for i := range ateletPods.Items {
		pod := &ateletPods.Items[i]
		if pod.Spec.NodeName != "" && portforward.IsPodReady(pod) {
			readyAtelet[pod.Spec.NodeName] = true
		}
	}

	// Inspect a live worker pod from the installed counter fixture so
	// admission-injected tolerations, selectors, and extended device limits
	// (such as ate.dev/kvm on microVM) are discovered without hardcoding
	// platform or runtime rules.
	src := SubstrateCounterFixture()
	workerPods, err := clients.K8s.CoreV1().Pods(src.PoolNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: "ate.dev/worker-pool=" + src.PoolName,
	})
	if err != nil {
		t.Fatalf("listing worker pods for %s/%s: %v", src.PoolNamespace, src.PoolName, err)
	}
	samplePod := selectSampleWorkerPod(workerPods.Items)
	if samplePod == nil {
		t.Fatalf("no worker pod found for %s/%s (deploy with: %s)", src.PoolNamespace, src.PoolName, src.DeployWith)
	}

	nodeList, err := clients.K8s.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("listing nodes: %v", err)
	}

	byArch := eligibleWorkerNodes(nodeList.Items, readyAtelet, samplePod)
	preferredArch := nodeArchByName(nodeList.Items, samplePod.Spec.NodeName)
	return requireMultiNodeFromArch(t, byArch, preferredArch)
}

func requireMultiNodeFromArch(t testing.TB, byArch map[string][]string, preferredArch string) []string {
	t.Helper()
	nodes, reason := selectMultiNode(byArch, preferredArch)
	if reason != "" {
		if MultiNodeRequired() {
			t.Fatal(reason + " (" + MultiNodeRequiredEnv + " is set)")
		} else {
			t.Skip(reason)
		}
		return nil
	}
	return nodes
}

func selectSampleWorkerPod(pods []corev1.Pod) *corev1.Pod {
	for i := range pods {
		if portforward.IsPodReady(&pods[i]) {
			return &pods[i]
		}
	}
	for i := range pods {
		if pods[i].Status.Phase == corev1.PodRunning {
			return &pods[i]
		}
	}
	if len(pods) > 0 {
		return &pods[0]
	}
	return nil
}

// eligibleWorkerNodes returns node names grouped by CPU architecture that can
// host workerPod and run a Ready atelet.
func eligibleWorkerNodes(nodes []corev1.Node, readyAtelet map[string]bool, workerPod *corev1.Pod) map[string][]string {
	extResources := requiredExtendedResources(workerPod)
	byArch := map[string][]string{}
	for i := range nodes {
		node := &nodes[i]
		if !nodeReady(node) || node.Spec.Unschedulable || !readyAtelet[node.Name] {
			continue
		}
		if !podToleratesNodeTaints(workerPod.Spec.Tolerations, node.Spec.Taints) {
			continue
		}
		if len(workerPod.Spec.NodeSelector) > 0 && !labels.SelectorFromSet(workerPod.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			continue
		}
		if !nodeMatchesAffinity(node, workerPod.Spec.Affinity) {
			continue
		}
		if !nodeHasExtendedResources(node, extResources) {
			continue
		}
		arch := nodeArch(node)
		if arch == "" {
			continue
		}
		byArch[arch] = append(byArch[arch], node.Name)
	}
	for arch := range byArch {
		slices.Sort(byArch[arch])
	}
	return byArch
}

func nodeArch(node *corev1.Node) string {
	if node.Status.NodeInfo.Architecture != "" {
		return node.Status.NodeInfo.Architecture
	}
	return node.Labels[corev1.LabelArchStable]
}

func nodeArchByName(nodes []corev1.Node, name string) string {
	if name == "" {
		return ""
	}
	for i := range nodes {
		if nodes[i].Name == name {
			return nodeArch(&nodes[i])
		}
	}
	return ""
}

// selectMultiNode returns an architecture group with at least two eligible
// nodes (preferring preferredArch), or a reason explaining why none exists.
func selectMultiNode(byArch map[string][]string, preferredArch string) (nodes []string, reason string) {
	if preferredArch != "" && len(byArch[preferredArch]) >= 2 {
		return byArch[preferredArch], ""
	}
	total := 0
	for _, arch := range slices.Sorted(maps.Keys(byArch)) {
		if arch == "" {
			continue
		}
		group := byArch[arch]
		total += len(group)
		if len(group) >= 2 {
			return group, ""
		}
	}
	if total >= 2 {
		return nil, fmt.Sprintf("cluster has %d eligible worker nodes, but fewer than 2 share the same CPU architecture", total)
	}
	return nil, fmt.Sprintf("cluster has %d eligible worker node(s); this test requires at least 2", total)
}

func nodeReady(node *corev1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func podToleratesNodeTaints(tolerations []corev1.Toleration, taints []corev1.Taint) bool {
	for i := range taints {
		taint := &taints[i]
		if taint.Effect != corev1.TaintEffectNoSchedule && taint.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		if !hasTolerationForTaint(tolerations, taint) {
			return false
		}
	}
	return true
}

func hasTolerationForTaint(tolerations []corev1.Toleration, taint *corev1.Taint) bool {
	logger := logr.Discard()
	for i := range tolerations {
		if tolerations[i].ToleratesTaint(logger, taint, false) {
			return true
		}
	}
	return false
}

func nodeMatchesAffinity(node *corev1.Node, affinity *corev1.Affinity) bool {
	if affinity == nil || affinity.NodeAffinity == nil || affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return true
	}
	terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		return false
	}
	for _, term := range terms {
		if nodeMatchesSelectorTerm(node, term) {
			return true
		}
	}
	return false
}

func nodeMatchesSelectorTerm(node *corev1.Node, term corev1.NodeSelectorTerm) bool {
	if len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0 {
		return false
	}
	for _, expr := range term.MatchExpressions {
		if !matchesNodeSelectorRequirement(node.Labels, expr) {
			return false
		}
	}
	fields := map[string]string{"metadata.name": node.Name}
	for _, field := range term.MatchFields {
		if !matchesNodeSelectorRequirement(fields, field) {
			return false
		}
	}
	return true
}

func matchesNodeSelectorRequirement(values map[string]string, req corev1.NodeSelectorRequirement) bool {
	val, exists := values[req.Key]
	switch req.Operator {
	case corev1.NodeSelectorOpIn:
		return exists && slices.Contains(req.Values, val)
	case corev1.NodeSelectorOpNotIn:
		return !exists || !slices.Contains(req.Values, val)
	case corev1.NodeSelectorOpExists:
		return exists
	case corev1.NodeSelectorOpDoesNotExist:
		return !exists
	case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
		if !exists || len(req.Values) != 1 {
			return false
		}
		got, err1 := strconv.Atoi(val)
		want, err2 := strconv.Atoi(req.Values[0])
		if err1 != nil || err2 != nil {
			return false
		}
		if req.Operator == corev1.NodeSelectorOpGt {
			return got > want
		}
		return got < want
	default:
		return false
	}
}

// requiredExtendedResources collects custom device-plugin resources (names
// containing "/", such as ate.dev/kvm for microVM workers) requested by pod so
// nodes that do not advertise them are excluded.
func requiredExtendedResources(pod *corev1.Pod) corev1.ResourceList {
	res := corev1.ResourceList{}
	for _, c := range pod.Spec.Containers {
		for name, qty := range containerExtendedResources(c) {
			cur := res[name]
			cur.Add(qty)
			res[name] = cur
		}
	}
	for _, c := range pod.Spec.InitContainers {
		for name, qty := range containerExtendedResources(c) {
			if cur, ok := res[name]; !ok || qty.Cmp(cur) > 0 {
				res[name] = qty
			}
		}
	}
	return res
}

func containerExtendedResources(c corev1.Container) corev1.ResourceList {
	perContainer := corev1.ResourceList{}
	for name, qty := range c.Resources.Requests {
		if strings.Contains(string(name), "/") && qty.Sign() > 0 {
			perContainer[name] = qty
		}
	}
	for name, qty := range c.Resources.Limits {
		if strings.Contains(string(name), "/") && qty.Sign() > 0 {
			if cur, ok := perContainer[name]; !ok || qty.Cmp(cur) > 0 {
				perContainer[name] = qty
			}
		}
	}
	return perContainer
}

func nodeHasExtendedResources(node *corev1.Node, need corev1.ResourceList) bool {
	for name, qty := range need {
		alloc, ok := node.Status.Allocatable[name]
		if !ok || alloc.Cmp(qty) < 0 {
			return false
		}
	}
	return true
}
