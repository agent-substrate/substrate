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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMultiNodeRequired(t *testing.T) {
	for _, tc := range []struct {
		name string
		val  string
		want bool
	}{
		{"unset", "", false},
		{"false", "false", false},
		{"true", "true", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(MultiNodeRequiredEnv, tc.val)
			if got := MultiNodeRequired(); got != tc.want {
				t.Errorf("MultiNodeRequired() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestRequireMultiNodeCount(t *testing.T) {
	tests := []struct {
		name     string
		count    int
		required string
		wantSkip bool
		wantFail bool
	}{
		{name: "two nodes run", count: 2},
		{name: "two nodes run when required", count: 2, required: "true"},
		{name: "one node skips", count: 1, wantSkip: true},
		{name: "one node fails when required", count: 1, required: "true", wantFail: true},
		{name: "zero nodes skip", count: 0, wantSkip: true},
		{name: "zero nodes fail when required", count: 0, required: "true", wantFail: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(MultiNodeRequiredEnv, tt.required)
			rec := &recordingTB{TB: t}
			requireMultiNodeCount(rec, tt.count)
			if rec.Skipped() != tt.wantSkip || rec.Failed() != tt.wantFail {
				t.Fatalf("skipped=%v (%q) failed=%v (%q), want skip=%v fail=%v",
					rec.Skipped(), rec.skipped, rec.Failed(), rec.failed, tt.wantSkip, tt.wantFail)
			}
		})
	}
}

func makeReadyTestNode(name string, ready, unschedulable bool) corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.NodeSpec{Unschedulable: unschedulable},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}},
		},
	}
}

func TestCountReadyAteletNodes(t *testing.T) {
	tests := []struct {
		name        string
		nodes       []corev1.Node
		readyAtelet map[string]bool
		want        int
	}{
		{
			name:        "ready schedulable node with atelet counted",
			nodes:       []corev1.Node{makeReadyTestNode("node-a", true, false)},
			readyAtelet: map[string]bool{"node-a": true},
			want:        1,
		},
		{
			name:        "not ready node excluded",
			nodes:       []corev1.Node{makeReadyTestNode("node-a", false, false)},
			readyAtelet: map[string]bool{"node-a": true},
			want:        0,
		},
		{
			name:        "cordoned node excluded",
			nodes:       []corev1.Node{makeReadyTestNode("node-a", true, true)},
			readyAtelet: map[string]bool{"node-a": true},
			want:        0,
		},
		{
			name:        "node without ready atelet excluded",
			nodes:       []corev1.Node{makeReadyTestNode("node-a", true, false)},
			readyAtelet: map[string]bool{},
			want:        0,
		},
		{
			name: "counts only eligible nodes",
			nodes: []corev1.Node{
				makeReadyTestNode("node-a", true, false),
				makeReadyTestNode("node-b", true, false),
				makeReadyTestNode("node-cordoned", true, true),
				makeReadyTestNode("node-no-atelet", true, false),
			},
			readyAtelet: map[string]bool{"node-a": true, "node-b": true, "node-cordoned": true},
			want:        2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := countReadyAteletNodes(tt.nodes, tt.readyAtelet); got != tt.want {
				t.Errorf("countReadyAteletNodes() = %d, want %d", got, tt.want)
			}
		})
	}
}
