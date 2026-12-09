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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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

func TestRequireMultiNodeFromArch(t *testing.T) {
	tests := []struct {
		name          string
		byArch        map[string][]string
		preferredArch string
		required      string
		wantNodes     []string
		wantSkip      bool
		wantFail      bool
	}{
		{
			name:      "two nodes run",
			byArch:    map[string][]string{"amd64": {"node-a", "node-b"}},
			wantNodes: []string{"node-a", "node-b"},
		},
		{
			name:      "two nodes run when required",
			byArch:    map[string][]string{"amd64": {"node-a", "node-b"}},
			required:  "true",
			wantNodes: []string{"node-a", "node-b"},
		},
		{
			name:     "one node skips",
			byArch:   map[string][]string{"amd64": {"node-a"}},
			wantSkip: true,
		},
		{
			name:     "one node fails when required",
			byArch:   map[string][]string{"amd64": {"node-a"}},
			required: "true",
			wantFail: true,
		},
		{
			name:     "zero nodes skip",
			byArch:   map[string][]string{},
			wantSkip: true,
		},
		{
			name:     "zero nodes fail when required",
			byArch:   map[string][]string{},
			required: "true",
			wantFail: true,
		},
		{
			name:     "split across architectures skips",
			byArch:   map[string][]string{"amd64": {"node-a"}, "arm64": {"node-b"}},
			wantSkip: true,
		},
		{
			name:     "split across architectures fails when required",
			byArch:   map[string][]string{"amd64": {"node-a"}, "arm64": {"node-b"}},
			required: "true",
			wantFail: true,
		},
		{
			name:      "picks architecture with at least two nodes",
			byArch:    map[string][]string{"amd64": {"node-a"}, "arm64": {"node-b", "node-c"}},
			required:  "true",
			wantNodes: []string{"node-b", "node-c"},
		},
		{
			name:          "prefers sample pod architecture when both qualify",
			byArch:        map[string][]string{"amd64": {"node-a", "node-b"}, "arm64": {"node-c", "node-d"}},
			preferredArch: "arm64",
			required:      "true",
			wantNodes:     []string{"node-c", "node-d"},
		},
		{
			name:     "empty architecture ignored",
			byArch:   map[string][]string{"": {"node-a", "node-b"}},
			wantSkip: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(MultiNodeRequiredEnv, tt.required)
			rec := &recordingTB{TB: t}
			nodes := requireMultiNodeFromArch(rec, tt.byArch, tt.preferredArch)
			if rec.Skipped() != tt.wantSkip || rec.Failed() != tt.wantFail {
				t.Fatalf("skipped=%v (%q) failed=%v (%q), want skip=%v fail=%v",
					rec.Skipped(), rec.skipped, rec.Failed(), rec.failed, tt.wantSkip, tt.wantFail)
			}
			if !slices.Equal(nodes, tt.wantNodes) {
				t.Errorf("nodes = %v, want %v", nodes, tt.wantNodes)
			}
		})
	}
}

type testNodeSpec struct {
	name          string
	arch          string
	labels        map[string]string
	taints        []corev1.Taint
	notReady      bool
	unschedulable bool
	noKVM         bool
}

func makeTestNode(spec testNodeSpec) corev1.Node {
	readyStatus := corev1.ConditionTrue
	if spec.notReady {
		readyStatus = corev1.ConditionFalse
	}
	nodeLabels := spec.labels
	if nodeLabels == nil {
		nodeLabels = map[string]string{"pool": "workers"}
	}
	allocatable := corev1.ResourceList{
		corev1.ResourceName("ate.dev/kvm"): resource.MustParse("1"),
	}
	if spec.noKVM {
		allocatable = corev1.ResourceList{}
	}
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   spec.name,
			Labels: nodeLabels,
		},
		Spec: corev1.NodeSpec{
			Unschedulable: spec.unschedulable,
			Taints:        spec.taints,
		},
		Status: corev1.NodeStatus{
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: readyStatus}},
			NodeInfo:    corev1.NodeSystemInfo{Architecture: spec.arch},
			Allocatable: allocatable,
		},
	}
}

func TestEligibleWorkerNodes(t *testing.T) {
	workerPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"pool": "workers"},
			Tolerations: []corev1.Toleration{
				{Key: "ate.dev/sandboxClass", Operator: corev1.TolerationOpEqual, Value: "microvm", Effect: corev1.TaintEffectNoSchedule},
			},
			Affinity: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key:      "zone",
								Operator: corev1.NodeSelectorOpNotIn,
								Values:   []string{"blocked"},
							}},
						}},
					},
				},
			},
			Containers: []corev1.Container{{
				Name: "worker",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName("ate.dev/kvm"): resource.MustParse("1"),
					},
				},
			}},
		},
	}

	nodeTests := []struct {
		name        string
		spec        testNodeSpec
		hasAtelet   bool
		wantInclude bool
	}{
		{
			name:        "eligible node",
			spec:        testNodeSpec{name: "worker-a", arch: "amd64"},
			hasAtelet:   true,
			wantInclude: true,
		},
		{
			name: "tolerated NoSchedule and PreferNoSchedule taints",
			spec: testNodeSpec{
				name: "worker-b",
				arch: "amd64",
				taints: []corev1.Taint{
					{Key: "ate.dev/sandboxClass", Value: "microvm", Effect: corev1.TaintEffectNoSchedule},
					{Key: "soft", Value: "1", Effect: corev1.TaintEffectPreferNoSchedule},
				},
			},
			hasAtelet:   true,
			wantInclude: true,
		},
		{
			name:      "not ready excluded",
			spec:      testNodeSpec{name: "not-ready", arch: "amd64", notReady: true},
			hasAtelet: true,
		},
		{
			name:      "cordoned excluded",
			spec:      testNodeSpec{name: "cordoned", arch: "amd64", unschedulable: true},
			hasAtelet: true,
		},
		{
			name:      "missing atelet excluded",
			spec:      testNodeSpec{name: "no-atelet", arch: "amd64"},
			hasAtelet: false,
		},
		{
			name: "untolerated taint excluded",
			spec: testNodeSpec{
				name: "system-infra",
				arch: "amd64",
				taints: []corev1.Taint{
					{Key: "ate.dev/workloadType", Value: "ate-system-infra", Effect: corev1.TaintEffectNoSchedule},
				},
			},
			hasAtelet: true,
		},
		{
			name:      "mismatched nodeSelector excluded",
			spec:      testNodeSpec{name: "wrong-selector", arch: "amd64", labels: map[string]string{"pool": "other"}},
			hasAtelet: true,
		},
		{
			name:      "mismatched nodeAffinity excluded",
			spec:      testNodeSpec{name: "wrong-affinity", arch: "amd64", labels: map[string]string{"pool": "workers", "zone": "blocked"}},
			hasAtelet: true,
		},
		{
			name:      "missing extended resource excluded",
			spec:      testNodeSpec{name: "no-kvm", arch: "amd64", noKVM: true},
			hasAtelet: true,
		},
		{
			name:      "unknown architecture excluded",
			spec:      testNodeSpec{name: "no-arch", arch: ""},
			hasAtelet: true,
		},
	}

	for _, tt := range nodeTests {
		t.Run(tt.name, func(t *testing.T) {
			readyAtelet := map[string]bool{}
			if tt.hasAtelet {
				readyAtelet[tt.spec.name] = true
			}
			got := eligibleWorkerNodes([]corev1.Node{makeTestNode(tt.spec)}, readyAtelet, workerPod)
			var want []string
			if tt.wantInclude {
				want = []string{tt.spec.name}
			}
			if !slices.Equal(got[tt.spec.arch], want) {
				t.Errorf("eligibleWorkerNodes()[%q] = %v, want %v", tt.spec.arch, got[tt.spec.arch], want)
			}
		})
	}

	t.Run("groups and sorts by architecture", func(t *testing.T) {
		nodes := []corev1.Node{
			makeTestNode(testNodeSpec{name: "worker-b", arch: "amd64"}),
			makeTestNode(testNodeSpec{name: "worker-arm", arch: "arm64"}),
			makeTestNode(testNodeSpec{name: "worker-a", arch: "amd64"}),
		}
		readyAtelet := map[string]bool{
			"worker-a":   true,
			"worker-b":   true,
			"worker-arm": true,
		}
		got := eligibleWorkerNodes(nodes, readyAtelet, workerPod)
		if want := []string{"worker-a", "worker-b"}; !slices.Equal(got["amd64"], want) {
			t.Errorf("amd64 eligible nodes = %v, want %v", got["amd64"], want)
		}
		if want := []string{"worker-arm"}; !slices.Equal(got["arm64"], want) {
			t.Errorf("arm64 eligible nodes = %v, want %v", got["arm64"], want)
		}
	})

	t.Run("empty nodeAffinity terms match nothing", func(t *testing.T) {
		node := makeTestNode(testNodeSpec{name: "worker-a", arch: "amd64"})
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{},
					},
				},
			},
		}
		got := eligibleWorkerNodes([]corev1.Node{node}, map[string]bool{"worker-a": true}, pod)
		if len(got) != 0 {
			t.Errorf("eligibleWorkerNodes() = %v, want empty", got)
		}
	})

	t.Run("init container extended resource required", func(t *testing.T) {
		nodeNoKVM := makeTestNode(testNodeSpec{name: "no-kvm", arch: "amd64", noKVM: true})
		nodeWithKVM := makeTestNode(testNodeSpec{name: "with-kvm", arch: "amd64"})
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{
					Name: "init",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("ate.dev/kvm"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		got := eligibleWorkerNodes(
			[]corev1.Node{nodeNoKVM, nodeWithKVM},
			map[string]bool{"no-kvm": true, "with-kvm": true},
			pod,
		)
		if want := []string{"with-kvm"}; !slices.Equal(got["amd64"], want) {
			t.Errorf("amd64 eligible nodes = %v, want %v", got["amd64"], want)
		}
	})
}
