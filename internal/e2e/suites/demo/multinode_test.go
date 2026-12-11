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

package demo

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestMultiNodeDetachResume verifies that a suspended actor detaches from its
// original node and resumes on a different node with its memory, durable-dir
// file, and rootfs state intact. Each subtest pins the actor to node A,
// suspends it, repoints its WorkerSelector to node B, and resumes immediately
// so the control plane triggers on-demand detach from node A before restoring
// from object storage on node B.
func TestMultiNodeDetachResume(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clients := e2e.GetClients()

	e2e.RequireMultiNode(t, ctx)

	src := e2e.SubstrateCounterFixture()
	existingWp, err := clients.SubstrateK8s.AteV1().WorkerPools(src.PoolNamespace).Get(ctx, src.PoolName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get WorkerPool %s/%s (deploy with: %s): %v", src.PoolNamespace, src.PoolName, src.DeployWith, err)
	}

	ns := e2e.CreateNamespace(t)
	poolAName := "multi-node-a"
	poolBName := "multi-node-b"

	// Let kube-scheduler place pool A on any eligible node, then place pool B
	// on a different node of the same architecture.
	tmplName := "multi-node-" + ns.Name
	at := e2e.CreateSubstrateCounterTemplate(ctx, t, clients, ns.Name, e2e.SubstrateTemplateOptions{
		Atespace:       demoAtespace,
		Name:           tmplName,
		PoolName:       poolAName,
		PoolReplicas:   1,
		PoolTemplate:   clonePoolTemplate(existingWp.Spec.Template),
		Labels:         map[string]string{"demo": ns.Name, "node-slot": "a"},
		SnapshotConfig: templateSnapshotConfig(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "ate-demo-"+tmplName),
		Modify: func(tmpl *ateapi.ActorTemplate) {
			// Match both pools at the template level; each actor narrows to
			// node-slot=a or node-slot=b via its own WorkerSelector.
			tmpl.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"demo": ns.Name}}
		},
	})

	workerA := waitForPoolWorkerActive(ctx, t, clients, ns.Name, poolAName, 2*time.Minute)
	nodeA := workerA.GetNodeName()
	if nodeA == "" {
		t.Fatalf("active worker %s/%s has empty nodeName", ns.Name, poolAName)
	}
	nodeAObj, err := clients.K8s.CoreV1().Nodes().Get(ctx, nodeA, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting node %q: %v", nodeA, err)
	}
	archA := nodeAObj.Labels[corev1.LabelArchStable]
	if archA == "" {
		archA = nodeAObj.Status.NodeInfo.Architecture
	}

	poolB := &atev1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      poolBName,
			Namespace: ns.Name,
			Labels:    map[string]string{"demo": ns.Name, "node-slot": "b"},
		},
		Spec: atev1.WorkerPoolSpec{
			Replicas:       1,
			WorkerImage:    existingWp.Spec.WorkerImage,
			SandboxClasses: slices.Clone(existingWp.Spec.SandboxClasses),
			Template:       excludeNodeAndMatchArch(existingWp.Spec.Template, nodeA, archA),
		},
	}
	if _, err := clients.SubstrateK8s.AteV1().WorkerPools(ns.Name).Create(ctx, poolB, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create WorkerPool %s/%s: %v", ns.Name, poolBName, err)
	}

	workerB := waitForPoolWorkerActive(ctx, t, clients, ns.Name, poolBName, 2*time.Minute)
	nodeB := workerB.GetNodeName()
	if nodeB == "" || nodeB == nodeA {
		t.Fatalf("pool B worker landed on node %q, want a different node than %q", nodeB, nodeA)
	}
	t.Logf("Running multi-node detach/resume across %q -> %q", nodeA, nodeB)

	tests := []struct {
		name        string
		prefix      string
		mode        ateapi.DurabilityMode
		wantStorage ateapi.SnapshotStorageState
	}{
		{
			name:        "AsyncSuspend",
			prefix:      "multinode-async",
			mode:        ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
			wantStorage: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING,
		},
		{
			name:        "SyncSuspend",
			prefix:      "multinode-sync",
			mode:        ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
			wantStorage: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runMultiNodeDetachResume(t, clients, ns, at, nodeA, nodeB, tc.prefix, tc.mode, tc.wantStorage)
		})
	}
}

func runMultiNodeDetachResume(t *testing.T, clients *e2e.Clients, ns *e2e.Namespace, at *ateapi.ActorTemplate, nodeA, nodeB, prefix string, mode ateapi.DurabilityMode, wantStorage ateapi.SnapshotStorageState) {
	ctx := t.Context()
	actorName := prefix + "-" + ns.Name
	actorRef := &ateapi.ObjectRef{Atespace: demoAtespace, Name: actorName}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, _ = e2e.RetryAborted(t, cleanupCtx, clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{Actor: actorRef})
	})

	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:       &ateapi.ResourceMetadata{Atespace: demoAtespace, Name: actorName},
			ActorTemplate:  e2e.TemplateRef(at),
			WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"node-slot": "a"}},
		},
	}); err != nil {
		t.Fatalf("CreateActor %q: %v", actorName, err)
	}

	resumedA, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef})
	if err != nil {
		t.Fatalf("ResumeActor %q on %s: %v", actorName, nodeA, err)
	}
	waitForActorState(ctx, t, clients, actorName, ateapi.ActorState_ACTOR_STATE_RUNNING)

	statusA := resumedA.GetActor().GetStatus()
	if got := statusA.GetAssignedNode(); got != nodeA {
		t.Fatalf("initial AssignedNode = %q, want %q", got, nodeA)
	}
	if got := statusA.GetWorkerAssignment().GetNodeName(); got != nodeA {
		t.Fatalf("initial WorkerAssignment.NodeName = %q, want %q", got, nodeA)
	}
	initialWorkerPod := statusA.GetWorkerAssignment().GetWorkerPod()

	resp, err := callActor(t, resources.ActorRefFromObjectRef(actorRef))
	if err != nil {
		t.Fatalf("callActor %q on %s: %v", actorName, nodeA, err)
	}
	validateCounterResponse(t, resp, "on "+nodeA, 1, 1)
	validateRootfsCounter(t, resp, "on "+nodeA, 1)

	suspended, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
		Actor:   actorRef,
		Options: &ateapi.SuspendOptions{Mode: mode},
	})
	if err != nil {
		t.Fatalf("SuspendActor(%v) %q: %v", mode, actorName, err)
	}
	localSnap := getLocalSnapshotFromActor(t, suspended.GetActor())
	if localSnap.node != nodeA {
		t.Fatalf("local snapshot node = %q, want %q", localSnap.node, nodeA)
	}
	if got := localSnap.snap.GetDurableSnapshot().GetState(); got != wantStorage {
		t.Fatalf("suspended snapshot DurableSnapshot.State = %v, want %v", got, wantStorage)
	}

	// Narrow WorkerSelector to node B's pool. Because node A no longer has a
	// matching worker, the next ResumeActor triggers on-demand detach from
	// node A before restoring the snapshot on node B.
	updateActorWorkerSelector(ctx, t, clients, actorRef, map[string]string{"node-slot": "b"})

	resumedB, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef})
	if err != nil {
		t.Fatalf("ResumeActor %q on %s: %v", actorName, nodeB, err)
	}
	waitForActorState(ctx, t, clients, actorName, ateapi.ActorState_ACTOR_STATE_RUNNING)

	after, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef})
	if err != nil {
		t.Fatalf("GetActor %q after resume on %s: %v", actorName, nodeB, err)
	}
	statusB := after.GetStatus()
	if got := resumedB.GetActor().GetStatus().GetAssignedNode(); got != nodeB {
		t.Fatalf("ResumeActor AssignedNode = %q, want %q (not %q)", got, nodeB, nodeA)
	}
	if got := statusB.GetAssignedNode(); got != nodeB {
		t.Fatalf("AssignedNode after cross-node resume = %q, want %q (not %q)", got, nodeB, nodeA)
	}
	if got := statusB.GetWorkerAssignment().GetNodeName(); got != nodeB {
		t.Fatalf("WorkerAssignment.NodeName = %q, want %q", got, nodeB)
	}
	if got := statusB.GetWorkerAssignment().GetWorkerPod(); got == "" || got == initialWorkerPod {
		t.Fatalf("WorkerAssignment.WorkerPod = %q, want a different pod than %q", got, initialWorkerPod)
	}
	for _, snap := range statusB.GetSnapshots() {
		if snap.GetLocality() == nodeA {
			t.Errorf("snapshot %q still reports locality on %q after detach", snap.GetUuid(), nodeA)
		}
	}
	if got := durableSnapshot(statusB).GetUuid(); got != localSnap.uuid {
		t.Errorf("durable snapshot uuid after cross-node resume = %q, want %q", got, localSnap.uuid)
	}

	resp, err = callActor(t, resources.ActorRefFromObjectRef(actorRef))
	if err != nil {
		t.Fatalf("callActor %q on %s: %v", actorName, nodeB, err)
	}
	validateCounterResponse(t, resp, "on "+nodeB+" after detach", 2, 2)
	validateRootfsCounter(t, resp, "on "+nodeB+" after detach", 2)

	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{Actor: actorRef}); err != nil {
		t.Fatalf("DeleteActor %q: %v", actorName, err)
	}
	if _, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetActor %q after delete: got %v, want NotFound", actorName, err)
	}
}

// clonePoolTemplate deep-copies base and drops ServiceAccountName, which is
// scoped to the source fixture's namespace.
func clonePoolTemplate(base *atev1.WorkerPoolPodTemplate) *atev1.WorkerPoolPodTemplate {
	tmpl := base.DeepCopy()
	if tmpl == nil {
		tmpl = &atev1.WorkerPoolPodTemplate{}
	}
	tmpl.ServiceAccountName = nil
	return tmpl
}

// excludeNodeAndMatchArch clones base and adds NodeAffinity rules excluding
// excludeNode and matching arch so kube-scheduler places the worker on another
// compatible node.
func excludeNodeAndMatchArch(base *atev1.WorkerPoolPodTemplate, excludeNode, arch string) *atev1.WorkerPoolPodTemplate {
	tmpl := clonePoolTemplate(base)

	excludeField := corev1.NodeSelectorRequirement{
		Key:      "metadata.name",
		Operator: corev1.NodeSelectorOpNotIn,
		Values:   []string{excludeNode},
	}
	var archExpr *corev1.NodeSelectorRequirement
	if arch != "" {
		archExpr = &corev1.NodeSelectorRequirement{
			Key:      corev1.LabelArchStable,
			Operator: corev1.NodeSelectorOpIn,
			Values:   []string{arch},
		}
	}
	if tmpl.NodeAffinity == nil {
		tmpl.NodeAffinity = &corev1.NodeAffinity{}
	}
	req := tmpl.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if req == nil || len(req.NodeSelectorTerms) == 0 {
		term := corev1.NodeSelectorTerm{
			MatchFields: []corev1.NodeSelectorRequirement{excludeField},
		}
		if archExpr != nil {
			term.MatchExpressions = []corev1.NodeSelectorRequirement{*archExpr}
		}
		tmpl.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{term},
		}
		return tmpl
	}
	for i := range req.NodeSelectorTerms {
		req.NodeSelectorTerms[i].MatchFields = append(req.NodeSelectorTerms[i].MatchFields, excludeField)
		if archExpr != nil {
			req.NodeSelectorTerms[i].MatchExpressions = append(req.NodeSelectorTerms[i].MatchExpressions, *archExpr)
		}
	}
	return tmpl
}

func updateActorWorkerSelector(ctx context.Context, t *testing.T, clients *e2e.Clients, actorRef *ateapi.ObjectRef, matchLabels map[string]string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		cur, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef})
		if err != nil {
			t.Fatalf("GetActor %q before UpdateActor: %v", actorRef.GetName(), err)
		}
		updated := proto.CloneOf(cur)
		updated.WorkerSelector = &ateapi.Selector{MatchLabels: matchLabels}
		_, err = clients.SubstrateAPI.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: updated})
		if err == nil {
			return
		}
		if status.Code(err) != codes.Aborted || time.Now().After(deadline) {
			t.Fatalf("UpdateActor %q workerSelector=%v: %v", actorRef.GetName(), matchLabels, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("UpdateActor %q canceled: %v", actorRef.GetName(), ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func waitForPoolWorkerActive(ctx context.Context, t *testing.T, clients *e2e.Clients, namespace, poolName string, timeout time.Duration) *ateapi.Worker {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		resp, err := clients.SubstrateAPI.ListWorkers(ctx, &ateapi.ListWorkersRequest{})
		lastErr = err
		if err == nil {
			for _, w := range resp.GetWorkers() {
				if w.GetWorkerNamespace() == namespace &&
					w.GetWorkerPool() == poolName &&
					w.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_ACTIVE &&
					w.GetStatus().GetRegisteredEpoch() != 0 {
					return w
				}
			}
		}
		if time.Now().After(deadline) {
			pods, podErr := clients.K8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
				LabelSelector: "ate.dev/worker-pool=" + poolName,
			})
			var diag []string
			if podErr == nil {
				for i := range pods.Items {
					p := &pods.Items[i]
					diag = append(diag, p.Name+"(node="+p.Spec.NodeName+"): "+e2e.DescribePodState(p))
				}
			}
			t.Fatalf("timed out after %v waiting for ACTIVE worker in %s/%s (last ListWorkers err: %v; pods: %s)",
				timeout, namespace, poolName, lastErr, strings.Join(diag, "; "))
		}
		select {
		case <-ctx.Done():
			t.Fatalf("canceled waiting for worker in %s/%s: %v", namespace, poolName, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}
