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
	"os"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/internal/portforward"
)

// MultiNodeRequiredEnv makes multi-node tests fail, rather than skip, on a
// cluster with fewer than two Ready, schedulable nodes running a Ready atelet
// pod. A multi-node e2e lane sets it so a misconfigured cluster cannot pass by
// skipping every multi-node check.
const MultiNodeRequiredEnv = "E2E_REQUIRE_MULTI_NODE"

// MultiNodeRequired reports whether the lane requires at least two eligible
// nodes.
func MultiNodeRequired() bool { return os.Getenv(MultiNodeRequiredEnv) == "true" }

// RequireMultiNode skips t unless at least two Ready, schedulable nodes have a
// Ready atelet pod. Under MultiNodeRequired it fails instead. It assumes any
// cluster with two or more such nodes has at least two same-architecture nodes
// eligible to run workers for the sandbox class under test.
func RequireMultiNode(t testing.TB, ctx context.Context) {
	t.Helper()
	clients := GetClients()

	ds, err := clients.K8s.AppsV1().DaemonSets(SystemNamespace()).Get(ctx, ResourceName("atelet"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting atelet DaemonSet: %v", err)
	}
	ateletPods, err := clients.K8s.CoreV1().Pods(SystemNamespace()).List(ctx, metav1.ListOptions{
		LabelSelector: metav1.FormatLabelSelector(ds.Spec.Selector),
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

	nodeList, err := clients.K8s.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("listing nodes: %v", err)
	}

	requireMultiNodeCount(t, countReadyAteletNodes(nodeList.Items, readyAtelet))
}

func requireMultiNodeCount(t testing.TB, count int) {
	t.Helper()
	if count >= 2 {
		return
	}
	reason := fmt.Sprintf("cluster has %d Ready, schedulable node(s) with a Ready atelet pod; this test requires at least 2", count)
	if MultiNodeRequired() {
		t.Fatal(reason + " (" + MultiNodeRequiredEnv + " is set)")
		return
	}
	t.Skip(reason)
}

func countReadyAteletNodes(nodes []corev1.Node, readyAtelet map[string]bool) int {
	count := 0
	for i := range nodes {
		node := &nodes[i]
		if nodeReady(node) && !node.Spec.Unschedulable && readyAtelet[node.Name] {
			count++
		}
	}
	return count
}

func nodeReady(node *corev1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}
