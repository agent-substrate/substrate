// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controllers

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/ptr"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/deviceplugin"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/testgolden"
	"go.ate.dev/substrate/internal/workercapacity"
)

func TestBuildDeploymentApplyConfig(t *testing.T) {
	requiredNodeAffinity := &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key:      "workload",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"substrate"},
				}},
			}},
		},
	}
	preferredNodeAffinity := &corev1.NodeAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
			Weight: 50,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key:      "disk",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"ssd"},
				}},
			},
		}},
	}
	tolerationSeconds := int64(300)
	toleration := corev1.Toleration{
		Key:               "dedicated",
		Operator:          corev1.TolerationOpEqual,
		Value:             "workerpool",
		Effect:            corev1.TaintEffectNoSchedule,
		TolerationSeconds: &tolerationSeconds,
	}

	tests := []struct {
		name string
		wp   *atev1.WorkerPool
		want *appsv1ac.DeploymentApplyConfiguration
	}{
		{
			name: "default workerpool",
			wp:   testWorkerPoolApplyConfig(nil),
			want: expectedDeploymentApplyConfig(nil),
		},
		{
			name: "with node selector",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				NodeSelector: map[string]string{
					"accelerator": "gpu",
					"topology":    "high-mem",
				},
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.WithNodeSelector(map[string]string{
					"accelerator": "gpu",
					"topology":    "high-mem",
				})
			}),
		},
		{
			name: "with tolerations",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				Tolerations: []corev1.Toleration{toleration},
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				// Template tolerations come first; the sandbox class toleration
				// is appended after them.
				podSpecAC.Tolerations = []corev1ac.TolerationApplyConfiguration{
					*corev1ac.Toleration().
						WithKey("dedicated").
						WithOperator(corev1.TolerationOpEqual).
						WithValue("workerpool").
						WithEffect(corev1.TaintEffectNoSchedule).
						WithTolerationSeconds(300),
					sandboxClassTolerationAC(atev1.SandboxClassGvisor),
				}
			}),
		},
		{
			name: "with node affinity",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				NodeAffinity: requiredNodeAffinity,
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.WithAffinity(corev1ac.Affinity().WithNodeAffinity(
					corev1ac.NodeAffinity().WithRequiredDuringSchedulingIgnoredDuringExecution(
						corev1ac.NodeSelector().WithNodeSelectorTerms(
							corev1ac.NodeSelectorTerm().WithMatchExpressions(
								corev1ac.NodeSelectorRequirement().
									WithKey("workload").
									WithOperator(corev1.NodeSelectorOpIn).
									WithValues("substrate"),
							),
						),
					),
				))
			}),
		},
		{
			name: "with priority class name",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				PriorityClassName: "interactive-workerpool",
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.WithPriorityClassName("interactive-workerpool")
			}),
		},
		{
			name: "with service account name",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				ServiceAccountName: ptr.To("substrate-worker"),
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.WithServiceAccountName("substrate-worker")
			}),
		},
		{
			name: "with resources",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.Containers[0].WithResources(corev1ac.ResourceRequirements().
					WithRequests(corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					}).
					WithLimits(corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					}))
			}),
		},
		{
			name: "with combined scheduling fields",
			wp: testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				NodeSelector: map[string]string{
					"accelerator": "gpu",
					"topology":    "high-mem",
				},
				Tolerations:       []corev1.Toleration{toleration},
				PriorityClassName: "interactive-workerpool",
				NodeAffinity:      preferredNodeAffinity,
			}),
			want: expectedDeploymentApplyConfig(func(podSpecAC *corev1ac.PodSpecApplyConfiguration) {
				podSpecAC.WithNodeSelector(map[string]string{
					"accelerator": "gpu",
					"topology":    "high-mem",
				})
				podSpecAC.Tolerations = []corev1ac.TolerationApplyConfiguration{
					*corev1ac.Toleration().
						WithKey("dedicated").
						WithOperator(corev1.TolerationOpEqual).
						WithValue("workerpool").
						WithEffect(corev1.TaintEffectNoSchedule).
						WithTolerationSeconds(300),
					sandboxClassTolerationAC(atev1.SandboxClassGvisor),
				}
				podSpecAC.WithPriorityClassName("interactive-workerpool")
				podSpecAC.WithAffinity(corev1ac.Affinity().WithNodeAffinity(
					corev1ac.NodeAffinity().WithPreferredDuringSchedulingIgnoredDuringExecution(
						corev1ac.PreferredSchedulingTerm().
							WithWeight(50).
							WithPreference(corev1ac.NodeSelectorTerm().WithMatchExpressions(
								corev1ac.NodeSelectorRequirement().
									WithKey("disk").
									WithOperator(corev1.NodeSelectorOpIn).
									WithValues("ssd"),
							)),
					),
				))
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildDeploymentApplyConfig(tt.wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("buildDeploymentApplyConfig() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBuildDeploymentApplyConfigMetadata(t *testing.T) {
	wp := testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
		Labels: map[string]atev1.WorkerPoolLabelValue{
			"project":             "agent-substrate",
			"team":                "compute",
			"ate.dev/worker-pool": "incorrect",
		},
		Annotations: map[string]string{
			"policy.example.com/exemption": "sandbox-host",
		},
	})

	got := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil)
	wantLabels := map[string]string{
		"project":             "agent-substrate",
		"team":                "compute",
		"ate.dev/worker-pool": wp.Name,
	}
	wantAnnotations := map[string]string{
		"policy.example.com/exemption": "sandbox-host",
	}

	if diff := cmp.Diff(wantLabels, got.Labels); diff != "" {
		t.Errorf("Deployment labels mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantAnnotations, got.Annotations); diff != "" {
		t.Errorf("Deployment annotations mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantLabels, got.Spec.Template.Labels); diff != "" {
		t.Errorf("pod-template labels mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantAnnotations, got.Spec.Template.Annotations); diff != "" {
		t.Errorf("pod-template annotations mismatch (-want +got):\n%s", diff)
	}
}

// sandboxClassTolerationAC is the toleration applySandboxClassToleration adds
// for class, in apply-configuration form for cmp against built pod specs.
func sandboxClassTolerationAC(class atev1.SandboxClass) corev1ac.TolerationApplyConfiguration {
	return *corev1ac.Toleration().
		WithKey(sandboxClassTaintKey).
		WithOperator(corev1.TolerationOpEqual).
		WithValue(string(class)).
		WithEffect(corev1.TaintEffectNoSchedule)
}

// TestSandboxClassToleration asserts every pool tolerates the
// ate.dev/sandboxClass taint for its own class, exactly once, with an empty
// class meaning the gvisor default, and that template tolerations survive
// alongside it.
func TestSandboxClassToleration(t *testing.T) {
	tests := []struct {
		name  string
		class atev1.SandboxClass
		want  string
	}{
		{"gvisor default", "", "gvisor"},
		{"gvisor explicit", atev1.SandboxClassGvisor, "gvisor"},
		{"microvm", atev1.SandboxClassMicroVM, "microvm"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wp := testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
				Tolerations: []corev1.Toleration{{
					Key:      "dedicated",
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoSchedule,
				}},
			})
			wp.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: tt.class}}
			ps := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec.Template.Spec

			var classValues []string
			hasTemplateToleration := false
			for _, tol := range ps.Tolerations {
				if tol.Key == nil {
					continue
				}
				switch *tol.Key {
				case sandboxClassTaintKey:
					if tol.Operator == nil || *tol.Operator != corev1.TolerationOpEqual ||
						tol.Effect == nil || *tol.Effect != corev1.TaintEffectNoSchedule || tol.Value == nil {
						t.Errorf("sandbox class toleration = %+v, want Equal/NoSchedule with a value", tol)
						continue
					}
					classValues = append(classValues, *tol.Value)
				case "dedicated":
					hasTemplateToleration = true
				}
			}
			if len(classValues) != 1 || classValues[0] != tt.want {
				t.Errorf("%s toleration values = %v, want exactly [%s]", sandboxClassTaintKey, classValues, tt.want)
			}
			if !hasTemplateToleration {
				t.Errorf("template toleration was dropped; the class toleration must be additive")
			}
		})
	}
}

// TestMicroVMPodShape asserts the micro-VM sandbox class requests the host
// devices as extended resources (served by atelet's device plugin) and
// bind-mounts the tun device; other classes get none of it. Placement comes
// from the device request, so no nodeSelector is added.
func TestMicroVMPodShape(t *testing.T) {
	limits := func(name string, qty string) *atev1.WorkerPoolPodTemplate {
		return &atev1.WorkerPoolPodTemplate{Resources: &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:        resource.MustParse("1"),
				corev1.ResourceName(name): resource.MustParse(qty),
			},
		}}
	}
	requests := func(name string, qty string) *atev1.WorkerPoolPodTemplate {
		return &atev1.WorkerPoolPodTemplate{Resources: &corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceName(name): resource.MustParse(qty)},
		}}
	}
	both := func(name string, qty string) *atev1.WorkerPoolPodTemplate {
		return &atev1.WorkerPoolPodTemplate{Resources: &corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceName(name): resource.MustParse(qty)},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:        resource.MustParse("1"),
				corev1.ResourceName(name): resource.MustParse(qty),
			},
		}}
	}
	tests := []struct {
		name         string
		class        atev1.SandboxClass
		template     *atev1.WorkerPoolPodTemplate
		wantResource string
	}{
		{"gvisor default", "", nil, ""},
		{"gvisor explicit", atev1.SandboxClassGvisor, nil, ""},
		{"microvm default", atev1.SandboxClassMicroVM, nil, deviceplugin.ResourceHypervisor},
		{"microvm hypervisor limit", atev1.SandboxClassMicroVM, limits(deviceplugin.ResourceHypervisor, "1"), deviceplugin.ResourceHypervisor},
		// A worker drives one VMM, so any named quantity becomes one unit.
		{"microvm hypervisor limit of 2", atev1.SandboxClassMicroVM, limits(deviceplugin.ResourceHypervisor, "2"), deviceplugin.ResourceHypervisor},
		{"microvm hypervisor request", atev1.SandboxClassMicroVM, requests(deviceplugin.ResourceHypervisor, "1"), deviceplugin.ResourceHypervisor},
		{"microvm hypervisor request and limit of 2", atev1.SandboxClassMicroVM, both(deviceplugin.ResourceHypervisor, "2"), deviceplugin.ResourceHypervisor},
		// A template from before ate.dev/hypervisor gets the new resource.
		{"microvm kvm limit", atev1.SandboxClassMicroVM, limits(deviceplugin.ResourceKVM, "1"), deviceplugin.ResourceHypervisor},
		{"microvm kvm request and limit of 2", atev1.SandboxClassMicroVM, both(deviceplugin.ResourceKVM, "2"), deviceplugin.ResourceHypervisor},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wp := testWorkerPoolApplyConfig(nil)
			wp.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: tt.class}}
			wp.Spec.Template = tt.template
			var before *corev1.ResourceRequirements
			if tt.template != nil {
				before = tt.template.Resources.DeepCopy()
			}
			ps := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec.Template.Spec
			if tt.template != nil && !equality.Semantic.DeepEqual(before, tt.template.Resources) {
				t.Errorf("building the Deployment mutated the WorkerPool's resources: got %v, want %v", tt.template.Resources, before)
			}
			for _, arg := range ps.Containers[0].Args {
				if strings.HasPrefix(arg, "--hypervisor") {
					t.Errorf("unexpected hypervisor argument %q; ateworker detects the granted device", arg)
				}
			}
			if res := ps.Containers[0].Resources; res != nil && res.Requests != nil {
				for _, name := range []string{deviceplugin.ResourceHypervisor, deviceplugin.ResourceKVM} {
					if _, ok := (*res.Requests)[corev1.ResourceName(name)]; ok && tt.wantResource != "" {
						t.Errorf("request for %s left in place; the device is requested through its limit only", name)
					}
				}
			}
			if tt.template != nil && tt.template.Resources.Limits != nil {
				if qty, ok := deviceLimit(ps.Containers[0], string(corev1.ResourceCPU)); !ok || qty != "1" {
					t.Errorf("cpu limit = %q (present %v), want the template's 1", qty, ok)
				}
			}

			// The hypervisor device must come from the device plugin, never a
			// hostPath: a hostPath mount carries no cgroup device allow rule,
			// and the runtime denies it by default. /dev/net/tun is the
			// opposite — allowed by default, so it is bind-mounted.
			for _, v := range ps.Volumes {
				if v.HostPath == nil || v.HostPath.Path == nil || *v.HostPath.Path == tunDevicePath {
					continue
				}
				if strings.HasPrefix(*v.HostPath.Path, "/dev/") {
					t.Errorf("device %q must be requested as a resource, not hostPath-mounted", *v.HostPath.Path)
				}
			}
			hasTunMount := false
			for _, v := range ps.Volumes {
				if v.HostPath == nil || v.HostPath.Path == nil || *v.HostPath.Path != tunDevicePath {
					continue
				}
				hasTunMount = true
				// Without CharDevice, kubelet would happily create a directory
				// there on a node where the tun module has yet to load.
				if v.HostPath.Type == nil || *v.HostPath.Type != corev1.HostPathCharDev {
					t.Errorf("%s hostPath type = %v, want CharDevice", tunDevicePath, v.HostPath.Type)
				}
			}
			if hasTunMount && !containerMountsPath(ps.Containers[0], tunDevicePath) {
				t.Errorf("%s is a pod volume but the worker container does not mount it", tunDevicePath)
			}

			hasDeviceRequest := false
			for _, name := range []string{deviceplugin.ResourceHypervisor, deviceplugin.ResourceKVM} {
				qty, ok := deviceLimit(ps.Containers[0], name)
				if name == tt.wantResource {
					hasDeviceRequest = ok
					if ok && qty != "1" {
						t.Errorf("%s limit = %s, want 1", name, qty)
					}
				} else if ok {
					t.Errorf("unexpected device request %s=%s", name, qty)
				}
			}

			// The device request handles placement, so the class must not also
			// pin a nodeSelector (which would re-introduce the hand-applied
			// label as a scheduling requirement).
			if _, hasSelector := ps.NodeSelector[sandboxClassTaintKey]; hasSelector {
				t.Errorf("nodeSelector on %s should be gone; placement comes from the device request", sandboxClassTaintKey)
			}
			wantMicroVM := tt.wantResource != ""
			if hasDeviceRequest != wantMicroVM || hasTunMount != wantMicroVM {
				t.Errorf("microvm shape: deviceRequest=%v tunMount=%v, want both %v",
					hasDeviceRequest, hasTunMount, wantMicroVM)
			}
		})
	}
}

// containerMountsPath reports whether c mounts anything at path.
func containerMountsPath(c corev1ac.ContainerApplyConfiguration, path string) bool {
	for _, m := range c.VolumeMounts {
		if m.MountPath != nil && *m.MountPath == path {
			return true
		}
	}
	return false
}

// deviceLimit returns the container's limit for an extended resource.
func deviceLimit(c corev1ac.ContainerApplyConfiguration, name string) (string, bool) {
	if c.Resources == nil || c.Resources.Limits == nil {
		return "", false
	}
	qty, ok := (*c.Resources.Limits)[corev1.ResourceName(name)]
	if !ok {
		return "", false
	}
	return qty.String(), true
}

// A pod template's own resource limits must survive the device requests being
// merged in.
func TestMicroVMDeviceRequestsPreserveTemplateResources(t *testing.T) {
	wp := testWorkerPoolApplyConfig(&atev1.WorkerPoolPodTemplate{
		Resources: &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
		},
	})
	wp.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: atev1.SandboxClassMicroVM}}
	c := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec.Template.Spec.Containers[0]

	if got, ok := deviceLimit(c, string(corev1.ResourceMemory)); !ok || got != "2Gi" {
		t.Errorf("memory limit = %q (present=%v), want 2Gi", got, ok)
	}
	if got, ok := deviceLimit(c, deviceplugin.ResourceHypervisor); !ok || got != "1" {
		t.Errorf("%s limit = %q (present=%v), want 1", deviceplugin.ResourceHypervisor, got, ok)
	}
}

// TestWorkerSecurityContextByClass asserts no worker runs privileged: every class
// drops ALL capabilities and adds back its fixed runtime-specific set. An empty
// class defaults to gVisor. The expected sets are independent of the production
// lists so adding an unnecessary capability fails the test.
func TestWorkerSecurityContextByClass(t *testing.T) {
	tests := []struct {
		name     string
		class    atev1.SandboxClass
		wantCaps []corev1.Capability
		// wantSeccompUnconfined holds for every class: both runsc's and
		// virtiofsd's sandbox pivot_root(), which the default profile denies.
		wantSeccompUnconfined bool
	}{
		{"gvisor default", "", []corev1.Capability{"NET_ADMIN", "SYS_ADMIN", "SETUID", "SETGID", "DAC_OVERRIDE", "FOWNER", "CHOWN", "NET_RAW", "SETFCAP", "IPC_LOCK"}, true},
		{"gvisor explicit", atev1.SandboxClassGvisor, []corev1.Capability{"NET_ADMIN", "SYS_ADMIN", "SETUID", "SETGID", "DAC_OVERRIDE", "FOWNER", "CHOWN", "NET_RAW", "SETFCAP", "IPC_LOCK"}, true},
		{"microvm", atev1.SandboxClassMicroVM, []corev1.Capability{"NET_ADMIN", "SYS_ADMIN", "SETUID", "SETGID", "DAC_OVERRIDE", "FOWNER", "CHOWN", "SETFCAP", "FSETID", "SETPCAP"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wp := testWorkerPoolApplyConfig(nil)
			if tt.class != "" {
				wp.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: tt.class}}
			}
			sc := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec.Template.Spec.Containers[0].SecurityContext
			if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
				t.Errorf("AllowPrivilegeEscalation = %v, want false for every class", sc.AllowPrivilegeEscalation)
			}
			if sc.Privileged == nil || *sc.Privileged {
				t.Errorf("Privileged = %v, want false for every class", sc.Privileged)
			}
			if sc.RunAsUser == nil || *sc.RunAsUser != 0 || sc.RunAsGroup == nil || *sc.RunAsGroup != 0 {
				t.Errorf("RunAsUser/Group = %v/%v, want 0/0", sc.RunAsUser, sc.RunAsGroup)
			}
			if sc.Capabilities == nil {
				t.Fatalf("capabilities must be set so the default set is dropped")
			}
			if len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
				t.Errorf("capabilities drop = %v, want [ALL]", sc.Capabilities.Drop)
			}
			if diff := cmp.Diff(tt.wantCaps, sc.Capabilities.Add); diff != "" {
				t.Errorf("capabilities add mismatch (-want +got):\n%s", diff)
			}
			// Every class mounts inside the worker, which the default AppArmor
			// profile denies.
			if sc.AppArmorProfile == nil || sc.AppArmorProfile.Type == nil ||
				*sc.AppArmorProfile.Type != corev1.AppArmorProfileTypeUnconfined {
				t.Errorf("AppArmorProfile = %v, want Unconfined", sc.AppArmorProfile)
			}
			// Every class declares Unconfined explicitly so it does not depend on
			// the cluster leaving the seccomp profile unset.
			gotSeccompUnconfined := sc.SeccompProfile != nil && sc.SeccompProfile.Type != nil &&
				*sc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined
			if gotSeccompUnconfined != tt.wantSeccompUnconfined {
				t.Errorf("seccomp Unconfined = %v, want %v", gotSeccompUnconfined, tt.wantSeccompUnconfined)
			}
		})
	}
}

// TestTerminationGracePeriodSeconds asserts the pod's grace period is hardcoded to 3600s.
func TestTerminationGracePeriodSeconds(t *testing.T) {
	wp := testWorkerPoolApplyConfig(nil)
	ps := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec.Template.Spec
	if ps.TerminationGracePeriodSeconds == nil {
		t.Fatalf("TerminationGracePeriodSeconds not set")
	}
	if *ps.TerminationGracePeriodSeconds != 3600 {
		t.Errorf("TerminationGracePeriodSeconds = %d, want 3600", *ps.TerminationGracePeriodSeconds)
	}
}

// TestRolloutStrategy pins the rollout settings a pool edit rolls workers
// with: delete first, never surge, and a progress deadline that outlasts the
// actors' drain window.
func TestRolloutStrategy(t *testing.T) {
	wp := testWorkerPoolApplyConfig(nil)
	spec := buildDeploymentApplyConfig(wp, workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).Spec
	if spec.Strategy == nil || spec.Strategy.RollingUpdate == nil {
		t.Fatalf("Strategy.RollingUpdate not set")
	}
	if got := *spec.Strategy.Type; got != appsv1.RollingUpdateDeploymentStrategyType {
		t.Errorf("Strategy.Type = %q, want RollingUpdate", got)
	}
	ru := spec.Strategy.RollingUpdate
	if got := ru.MaxSurge.String(); got != "0" {
		t.Errorf("MaxSurge = %q, want 0", got)
	}
	if got := ru.MaxUnavailable.String(); got != "10%" {
		t.Errorf("MaxUnavailable = %q, want 10%%", got)
	}
	if spec.ProgressDeadlineSeconds == nil || *spec.ProgressDeadlineSeconds <= int32(workerTerminationGracePeriodSeconds) {
		t.Errorf("ProgressDeadlineSeconds = %v, want above the %ds grace period", spec.ProgressDeadlineSeconds, workerTerminationGracePeriodSeconds)
	}
}

// TestBuildDeploymentApplyConfigOTelEndpoint asserts the OTLP endpoint is set on
// the worker container only when one is configured, the resource identity
// always, since the worker also exports through atelet's relay, and that every
// ref the identity substitutes is declared ahead of it.
func TestBuildDeploymentApplyConfigOTelEndpoint(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	tests := []struct {
		name         string
		endpoint     string
		wantEndpoint bool
	}{
		{"endpoint empty", "", false},
		{"endpoint set", endpoint, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{Endpoint: tt.endpoint}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			env := envByName(c.Env)

			for _, k := range []string{"POD_UID", "POD_NAMESPACE", "WORKER_POOL_NAME"} {
				if _, ok := env[k]; !ok {
					t.Errorf("%s must always be set", k)
				}
			}

			got, ok := env["OTEL_EXPORTER_OTLP_ENDPOINT"]
			if ok != tt.wantEndpoint || got.value != tt.endpoint {
				t.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT = %q (set %t), want %q", got.value, ok, tt.endpoint)
			}
			resourceAttrs := env["OTEL_RESOURCE_ATTRIBUTES"].value

			wantKeys := []string{"k8s.namespace.name", "k8s.pod.name", "k8s.pod.uid", "k8s.node.name", "service.instance.id"}
			if diff := cmp.Diff(wantKeys, envAttrKeys(resourceAttrs)); diff != "" {
				t.Errorf("OTEL_RESOURCE_ATTRIBUTES keys (-want +got):\n%s", diff)
			}

			refs := envRefs(resourceAttrs)
			if len(refs) == 0 {
				t.Fatalf("OTEL_RESOURCE_ATTRIBUTES %q substitutes nothing, so the ref check below proves nothing", resourceAttrs)
			}
			raIdx := env["OTEL_RESOURCE_ATTRIBUTES"].index
			for _, ref := range refs {
				if _, ok := env[ref]; !ok {
					t.Errorf("%s must be set for OTEL_RESOURCE_ATTRIBUTES substitution", ref)
					continue
				}
				if env[ref].index > raIdx {
					t.Errorf("%s (index %d) must precede OTEL_RESOURCE_ATTRIBUTES (index %d)", ref, env[ref].index, raIdx)
				}
			}
		})
	}
}

// TestBuildDeploymentApplyConfigWorkerPprof asserts worker pprof env vars and
// port 6060 are added only when enabled, and contention rates only when positive.
func TestBuildDeploymentApplyConfigWorkerPprof(t *testing.T) {
	pprofEnvKeys := []string{
		"ATE_PPROF_LISTEN_ADDR",
		"GRPC_GO_SERVER_GOROUTINE_LABELS",
		"ATE_PPROF_MUTEX_FRACTION",
		"ATE_PPROF_BLOCK_RATE",
	}
	tests := []struct {
		name     string
		pprof    WorkerPprofSettings
		wantEnv  map[string]string
		wantPort bool
	}{
		{
			name:  "off leaves worker template unchanged",
			pprof: WorkerPprofSettings{Enabled: false, MutexFraction: 10, BlockRate: 1000000},
		},
		{
			name:  "on without positive rates",
			pprof: WorkerPprofSettings{Enabled: true, MutexFraction: 0, BlockRate: -1},
			wantEnv: map[string]string{
				"ATE_PPROF_LISTEN_ADDR":           ":6060",
				"GRPC_GO_SERVER_GOROUTINE_LABELS": "grpc.method=true",
			},
			wantPort: true,
		},
		{
			name:  "on with positive rates",
			pprof: WorkerPprofSettings{Enabled: true, MutexFraction: 10, BlockRate: 1000000},
			wantEnv: map[string]string{
				"ATE_PPROF_LISTEN_ADDR":           ":6060",
				"GRPC_GO_SERVER_GOROUTINE_LABELS": "grpc.method=true",
				"ATE_PPROF_MUTEX_FRACTION":        "10",
				"ATE_PPROF_BLOCK_RATE":            "1000000",
			},
			wantPort: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, tt.pprof, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil)
			c := d.Spec.Template.Spec.Containers[0]
			env := envByName(c.Env)
			for _, k := range pprofEnvKeys {
				got, ok := env[k]
				want, wantSet := tt.wantEnv[k]
				if ok != wantSet || (ok && got.value != want) {
					t.Errorf("%s = %q (present %v), want %q (present %v)", k, got.value, ok, want, wantSet)
				}
			}

			if !tt.wantPort {
				if diff := cmp.Diff(expectedDeploymentApplyConfig(nil), d); diff != "" {
					t.Errorf("disabled worker pprof changed deployment (-want +got):\n%s", diff)
				}
				return
			}

			var portNames []string
			var pprofPorts []corev1ac.ContainerPortApplyConfiguration
			for _, p := range c.Ports {
				if p.Name != nil {
					portNames = append(portNames, *p.Name)
					if *p.Name == "pprof" {
						pprofPorts = append(pprofPorts, p)
					}
				}
			}
			wantPorts := []string{"https", "connect", "readyz", "pprof"}
			if diff := cmp.Diff(wantPorts, portNames); diff != "" {
				t.Errorf("container port names mismatch (-want +got):\n%s", diff)
			}
			if len(pprofPorts) != 1 || pprofPorts[0].ContainerPort == nil || *pprofPorts[0].ContainerPort != 6060 ||
				pprofPorts[0].Protocol == nil || *pprofPorts[0].Protocol != corev1.ProtocolTCP {
				t.Errorf("pprof port = %+v, want 6060/TCP", pprofPorts)
			}
		})
	}
}

// TestBuildDeploymentApplyConfigMetricExportTuning asserts the export interval and
// per-export timeout reach the worker container only when each is set, with or
// without an endpoint, since the worker also exports through atelet's relay. The
// worker is invisible to the collector until its first successful export tick,
// so the kind stack shortens the SDK's 60s interval to keep that gap inside the
// e2e budget, and its 30s timeout so a failing tick cannot swallow three
// shortened intervals.
func TestBuildDeploymentApplyConfigMetricExportTuning(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	tests := []struct {
		name string
		otel workerOTelSettings
		want map[string]string // env name -> value; absent key means must not be set
	}{
		{
			name: "unset keeps SDK defaults",
			otel: workerOTelSettings{Endpoint: endpoint},
			want: nil,
		},
		{
			name: "both set with endpoint",
			otel: workerOTelSettings{Endpoint: endpoint, MetricExportInterval: "10000", MetricExportTimeout: "10000"},
			want: map[string]string{"OTEL_METRIC_EXPORT_INTERVAL": "10000", "OTEL_METRIC_EXPORT_TIMEOUT": "10000"},
		},
		{
			name: "interval alone",
			otel: workerOTelSettings{Endpoint: endpoint, MetricExportInterval: "10000"},
			want: map[string]string{"OTEL_METRIC_EXPORT_INTERVAL": "10000"},
		},
		{
			name: "timeout alone",
			otel: workerOTelSettings{Endpoint: endpoint, MetricExportTimeout: "10000"},
			want: map[string]string{"OTEL_METRIC_EXPORT_TIMEOUT": "10000"},
		},
		{
			name: "set without endpoint",
			otel: workerOTelSettings{MetricExportInterval: "10000", MetricExportTimeout: "10000"},
			want: map[string]string{"OTEL_METRIC_EXPORT_INTERVAL": "10000", "OTEL_METRIC_EXPORT_TIMEOUT": "10000"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), tt.otel, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			env := envByName(c.Env)
			for _, k := range []string{"OTEL_METRIC_EXPORT_INTERVAL", "OTEL_METRIC_EXPORT_TIMEOUT"} {
				got, ok := env[k]
				want, wantSet := tt.want[k]
				if ok != wantSet {
					t.Errorf("%s present = %v, want %v", k, ok, wantSet)
					continue
				}
				if ok && got.value != want {
					t.Errorf("%s = %q, want %q", k, got.value, want)
				}
			}
		})
	}
}

// TestBuildDeploymentApplyConfigTracesSamplerPropagation asserts the sampler
// env pair reaches the worker container with or without an endpoint, and the arg
// only alongside a sampler: an arg without a sampler name is dead config the
// SDK ignores.
func TestBuildDeploymentApplyConfigTracesSamplerPropagation(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	tests := []struct {
		name string
		otel workerOTelSettings
		want map[string]string // value by env name; absent key means must not be set
	}{
		{
			name: "unset keeps binary default",
			otel: workerOTelSettings{Endpoint: endpoint},
			want: nil,
		},
		{
			name: "sampler and arg with endpoint",
			otel: workerOTelSettings{Endpoint: endpoint, TracesSampler: "parentbased_traceidratio", TracesSamplerArg: "0.25"},
			want: map[string]string{"OTEL_TRACES_SAMPLER": "parentbased_traceidratio", "OTEL_TRACES_SAMPLER_ARG": "0.25"},
		},
		{
			name: "sampler alone",
			otel: workerOTelSettings{Endpoint: endpoint, TracesSampler: "parentbased_always_on"},
			want: map[string]string{"OTEL_TRACES_SAMPLER": "parentbased_always_on"},
		},
		{
			name: "arg alone stays unset",
			otel: workerOTelSettings{Endpoint: endpoint, TracesSamplerArg: "0.25"},
			want: nil,
		},
		{
			name: "set without endpoint",
			otel: workerOTelSettings{TracesSampler: "parentbased_traceidratio", TracesSamplerArg: "0.25"},
			want: map[string]string{"OTEL_TRACES_SAMPLER": "parentbased_traceidratio", "OTEL_TRACES_SAMPLER_ARG": "0.25"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), tt.otel, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			env := envByName(c.Env)
			for _, k := range []string{"OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG"} {
				got, ok := env[k]
				want, wantSet := tt.want[k]
				if ok != wantSet {
					t.Errorf("%s present = %v, want %v", k, ok, wantSet)
					continue
				}
				if ok && got.value != want {
					t.Errorf("%s = %q, want %q", k, got.value, want)
				}
			}
		})
	}
}

// TestBuildDeploymentApplyConfigTracesExporterPropagation asserts
// OTEL_TRACES_EXPORTER reaches the worker container only when set, with or
// without an endpoint.
func TestBuildDeploymentApplyConfigTracesExporterPropagation(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	tests := []struct {
		name    string
		otel    workerOTelSettings
		want    string
		wantSet bool
	}{
		{name: "unset keeps binary default", otel: workerOTelSettings{Endpoint: endpoint}},
		{name: "none with endpoint", otel: workerOTelSettings{Endpoint: endpoint, TracesExporter: "none"}, want: "none", wantSet: true},
		{name: "none without endpoint", otel: workerOTelSettings{TracesExporter: "none"}, want: "none", wantSet: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), tt.otel, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			got, ok := envByName(c.Env)["OTEL_TRACES_EXPORTER"]
			if ok != tt.wantSet || got.value != tt.want {
				t.Errorf("OTEL_TRACES_EXPORTER = %q (set %t), want %q (set %t)", got.value, ok, tt.want, tt.wantSet)
			}
		})
	}
}

// TestBuildDeploymentApplyConfigMetricsExporterPropagation asserts
// OTEL_METRICS_EXPORTER reaches the worker container only when set, with or
// without an endpoint.
func TestBuildDeploymentApplyConfigMetricsExporterPropagation(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	tests := []struct {
		name    string
		otel    workerOTelSettings
		want    string
		wantSet bool
	}{
		{name: "unset keeps binary default", otel: workerOTelSettings{Endpoint: endpoint}},
		{name: "none with endpoint", otel: workerOTelSettings{Endpoint: endpoint, MetricsExporter: "none"}, want: "none", wantSet: true},
		{name: "none without endpoint", otel: workerOTelSettings{MetricsExporter: "none"}, want: "none", wantSet: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), tt.otel, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			got, ok := envByName(c.Env)["OTEL_METRICS_EXPORTER"]
			if ok != tt.wantSet || got.value != tt.want {
				t.Errorf("OTEL_METRICS_EXPORTER = %q (set %t), want %q (set %t)", got.value, ok, tt.want, tt.wantSet)
			}
		})
	}
}

type envInfo struct {
	index int
	value string
}

var envRefPattern = regexp.MustCompile(`\$\(([A-Za-z_][A-Za-z0-9_]*)\)`)

// envRefs returns the distinct variables a value substitutes, first use first.
func envRefs(value string) []string {
	var refs []string
	seen := make(map[string]bool)
	for _, m := range envRefPattern.FindAllStringSubmatch(value, -1) {
		if seen[m[1]] {
			continue
		}
		seen[m[1]] = true
		refs = append(refs, m[1])
	}
	return refs
}

// envAttrKeys returns the attribute keys of an OTEL_RESOURCE_ATTRIBUTES value.
func envAttrKeys(value string) []string {
	var keys []string
	for _, pair := range strings.Split(value, ",") {
		if k, _, ok := strings.Cut(pair, "="); ok {
			keys = append(keys, k)
		}
	}
	return keys
}

func envByName(env []corev1ac.EnvVarApplyConfiguration) map[string]envInfo {
	m := make(map[string]envInfo, len(env))
	for i, e := range env {
		if e.Name == nil {
			continue
		}
		info := envInfo{index: i}
		if e.Value != nil {
			info.value = *e.Value
		}
		m[*e.Name] = info
	}
	return m
}

func testWorkerPoolApplyConfig(tmpl *atev1.WorkerPoolPodTemplate) *atev1.WorkerPool {
	return &atev1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool", Namespace: "default", UID: "uid"},
		Spec: atev1.WorkerPoolSpec{
			Replicas:    2,
			WorkerImage: "worker:v1",
			Template:    tmpl,
		},
	}
}

func expectedDeploymentApplyConfig(mutatePodSpec func(*corev1ac.PodSpecApplyConfiguration)) *appsv1ac.DeploymentApplyConfiguration {
	wp := testWorkerPoolApplyConfig(nil)

	podSpecAC := corev1ac.PodSpec().
		WithSecurityContext(corev1ac.PodSecurityContext().
			WithRunAsUser(0).
			WithRunAsGroup(0)).
		WithVolumes(
			corev1ac.Volume().
				WithName(workerCapacityVolume).
				WithDownwardAPI(corev1ac.DownwardAPIVolumeSource().
					WithItems(
						resourceFieldRefFile(workercapacity.CPULimitFile, "limits.cpu", milliCores),
						resourceFieldRefFile(workercapacity.MemoryLimitFile, "limits.memory", wholeBytes),
					)),
			corev1ac.Volume().
				WithName("ate-base").
				WithHostPath(corev1ac.HostPathVolumeSource().
					WithPath(nodepath.BasePath).
					WithType(corev1.HostPathDirectoryOrCreate)),
			corev1ac.Volume().
				WithName(atunnelIdentityVolume).
				WithProjected(corev1ac.ProjectedVolumeSource().
					WithSources(
						corev1ac.VolumeProjection().
							WithPodCertificate(corev1ac.PodCertificateProjection().
								WithSignerName("podidentity.podcert.ate.dev/identity").
								WithKeyType("ECDSAP256").
								WithCredentialBundlePath("credential-bundle.pem")),
						corev1ac.VolumeProjection().
							WithClusterTrustBundle(corev1ac.ClusterTrustBundleProjection().
								WithSignerName("podidentity.podcert.ate.dev/identity").
								WithLabelSelector(metav1ac.LabelSelector().
									WithMatchLabels(map[string]string{"podcert.ate.dev/canarying": "live"})).
								WithPath("trust-bundle.pem")),
					),
				),
			corev1ac.Volume().
				WithName(atunnelEgressTrustVolume).
				WithProjected(corev1ac.ProjectedVolumeSource().
					WithSources(
						corev1ac.VolumeProjection().
							WithClusterTrustBundle(corev1ac.ClusterTrustBundleProjection().
								WithSignerName("servicedns.podcert.ate.dev/identity").
								WithLabelSelector(metav1ac.LabelSelector().
									WithMatchLabels(map[string]string{"podcert.ate.dev/canarying": "live"})).
								WithPath("trust-bundle.pem")),
					),
				),
		).
		WithContainers(corev1ac.Container().
			WithName("worker").
			WithImage(wp.Spec.WorkerImage).
			WithArgs(
				"--pod-uid=$(POD_UID)",
				"--pod-ips=$(POD_IPS)",
				"--atunnel-listen-address=:443",
				"--atunnel-connect-listen-address=:8443",
				"--atunnel-credential-bundle="+atunnelIdentityMountPath+"/credential-bundle.pem",
				"--atunnel-trust-bundle="+atunnelIdentityMountPath+"/trust-bundle.pem",
				"--atunnel-client-identity="+installdefaults.RouterSPIFFEID(installdefaults.SystemNamespace),
				"--atunnel-egress-listen-address=0.0.0.0:15001",
				"--atunnel-egress-trust-bundle="+atunnelEgressTrustMountPath+"/trust-bundle.pem",
				"--dns-egress-policy="+egresspolicy.DNSEgressPolicyEnforceInAtunnel,
				"--preview=",
			).
			WithPorts(corev1ac.ContainerPort().
				WithName("https").
				WithContainerPort(443).
				WithProtocol(corev1.ProtocolTCP),
				corev1ac.ContainerPort().
					WithName("connect").
					WithContainerPort(8443).
					WithProtocol(corev1.ProtocolTCP),
				corev1ac.ContainerPort().
					WithName("readyz").
					WithContainerPort(8080).
					WithProtocol(corev1.ProtocolTCP)).
			WithReadinessProbe(corev1ac.Probe().
				WithHTTPGet(corev1ac.HTTPGetAction().
					WithPath("/readyz").
					WithPort(intstr.FromString("readyz")))).
			WithSecurityContext(corev1ac.SecurityContext().
				WithRunAsUser(0).
				WithRunAsGroup(0).
				WithPrivileged(false).
				WithAllowPrivilegeEscalation(false).
				WithCapabilities(corev1ac.Capabilities().
					WithDrop("ALL").
					WithAdd(workerGvisorCapabilities...)).
				WithAppArmorProfile(corev1ac.AppArmorProfile().
					WithType(corev1.AppArmorProfileTypeUnconfined)).
				WithSeccompProfile(corev1ac.SeccompProfile().
					WithType(corev1.SeccompProfileTypeUnconfined))).
			WithEnv(
				corev1ac.EnvVar().
					WithName("POD_UID").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("metadata.uid"))),
				corev1ac.EnvVar().
					WithName("POD_NAMESPACE").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("metadata.namespace"))),
				corev1ac.EnvVar().
					WithName("WORKER_POOL_NAME").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("metadata.labels['ate.dev/worker-pool']"))),
				corev1ac.EnvVar().
					WithName("POD_NAME").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("metadata.name"))),
				corev1ac.EnvVar().
					WithName("NODE_NAME").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("spec.nodeName"))),
				corev1ac.EnvVar().
					WithName("POD_IPS").
					WithValueFrom(corev1ac.EnvVarSource().
						WithFieldRef(corev1ac.ObjectFieldSelector().
							WithFieldPath("status.podIPs"))),
				corev1ac.EnvVar().
					WithName("OTEL_RESOURCE_ATTRIBUTES").
					WithValue(workerOTelResourceAttributes),
			).
			WithVolumeMounts(
				corev1ac.VolumeMount().
					WithName(workerCapacityVolume).
					WithMountPath(workercapacity.MountPath).
					WithReadOnly(true),
				corev1ac.VolumeMount().
					WithName("ate-base").
					WithMountPath(nodepath.BasePath).
					WithMountPropagation(corev1.MountPropagationHostToContainer),
				corev1ac.VolumeMount().
					WithName(atunnelIdentityVolume).
					WithMountPath(atunnelIdentityMountPath).
					WithReadOnly(true),
				corev1ac.VolumeMount().
					WithName(atunnelEgressTrustVolume).
					WithMountPath(atunnelEgressTrustMountPath).
					WithReadOnly(true),
			).
			WithResources(corev1ac.ResourceRequirements()))

	podSpecAC.NodeSelector = map[string]string{}
	podSpecAC.Tolerations = []corev1ac.TolerationApplyConfiguration{
		sandboxClassTolerationAC(atev1.SandboxClassGvisor),
	}
	podSpecAC.WithPriorityClassName("")
	podSpecAC.WithServiceAccountName("ateworker")
	podSpecAC.WithAutomountServiceAccountToken(false)
	podSpecAC.WithAffinity(corev1ac.Affinity())
	podSpecAC.WithTerminationGracePeriodSeconds(workerTerminationGracePeriodSeconds)
	if mutatePodSpec != nil {
		mutatePodSpec(podSpecAC)
	}

	return appsv1ac.Deployment(wp.Name, wp.Namespace).
		WithLabels(map[string]string{"ate.dev/worker-pool": wp.Name}).
		WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(atev1.GroupVersion.String()).
			WithKind("WorkerPool").
			WithName(wp.Name).
			WithUID(wp.UID).
			WithController(true).
			WithBlockOwnerDeletion(true)).
		WithSpec(appsv1ac.DeploymentSpec().
			WithReplicas(wp.Spec.Replicas).
			WithStrategy(appsv1ac.DeploymentStrategy().
				WithType(appsv1.RollingUpdateDeploymentStrategyType).
				WithRollingUpdate(appsv1ac.RollingUpdateDeployment().
					WithMaxSurge(intstr.FromInt32(0)).
					WithMaxUnavailable(intstr.FromString("10%")))).
			WithProgressDeadlineSeconds(4800).
			WithSelector(metav1ac.LabelSelector().
				WithMatchLabels(map[string]string{"ate.dev/worker-pool": wp.Name})).
			WithTemplate(corev1ac.PodTemplateSpec().
				WithLabels(map[string]string{"ate.dev/worker-pool": wp.Name}).
				WithSpec(podSpecAC)))
}

// TestBuildDeploymentAtunnelIdentitiesRelocatedNamespace pins the SPIFFE
// identities handed to worker to the controller's namespace. atunnel runs in
// the actor's pod, so it cannot derive atelet's or the router's namespace
// itself; if these carry the wrong one, the credential broker handshake and
// actor ingress both fail closed. Every other case here passes the canonical
// namespace and so would pass against a hardcoded value too.
func TestBuildDeploymentAtunnelIdentitiesRelocatedNamespace(t *testing.T) {
	const relocated = "substrate-test"

	c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, WorkerPprofSettings{}, relocated, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
		Spec.Template.Spec.Containers[0]

	want := map[string]string{
		"--atunnel-client-identity=": "spiffe://cluster.local/ns/substrate-test/sa/atenet-router",
		"--atunnel-broker-identity=": "spiffe://cluster.local/ns/substrate-test/sa/atelet",
	}
	for flag, wantVal := range want {
		var got string
		for _, arg := range c.Args {
			if strings.HasPrefix(arg, flag) {
				got = strings.TrimPrefix(arg, flag)
			}
		}
		if got == "" {
			t.Fatalf("no %s argument found in %v", flag, c.Args)
		}
		if got != wantVal {
			t.Errorf("%s%s, want %s%s", flag, got, flag, wantVal)
		}
	}
}

// TestBuildDeploymentAtunnelIdentitiesPrefixedServiceAccounts covers a
// deployment that renames the ServiceAccounts, which is what a packaging layer
// does when it prefixes every resource name. The SPIFFE ID embeds the
// ServiceAccount name, so identities built from the compiled-in defaults name
// accounts that do not exist and atunnel rejects the peer.
func TestBuildDeploymentAtunnelIdentitiesPrefixedServiceAccounts(t *testing.T) {
	const (
		namespace = "kagent-system"
		atelet    = "kagent-atelet"
		router    = "kagent-atenet-router"
	)

	c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, WorkerPprofSettings{}, namespace, atelet, router, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
		Spec.Template.Spec.Containers[0]

	want := map[string]string{
		"--atunnel-client-identity=": "spiffe://cluster.local/ns/kagent-system/sa/kagent-atenet-router",
		"--atunnel-broker-identity=": "spiffe://cluster.local/ns/kagent-system/sa/kagent-atelet",
	}
	for flag, wantVal := range want {
		var got string
		for _, arg := range c.Args {
			if strings.HasPrefix(arg, flag) {
				got = strings.TrimPrefix(arg, flag)
			}
		}
		if got != wantVal {
			t.Errorf("%s%s, want %s%s", flag, got, flag, wantVal)
		}
	}
}

// TestBuildDeploymentOmitsBrokerIdentityForCanonicalInstall pins the flag's
// absence. A WorkerPool may still pin a worker from before
// --atunnel-broker-identity existed, which exits on the unrecognized flag, so
// passing it would crashloop that pool's workers.
func TestBuildDeploymentOmitsBrokerIdentityForCanonicalInstall(t *testing.T) {
	c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, WorkerPprofSettings{},
		installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
		Spec.Template.Spec.Containers[0]

	for _, arg := range c.Args {
		if strings.HasPrefix(arg, "--atunnel-broker-identity=") {
			t.Fatalf("canonical install passed %q; a worker predating the flag exits on it", arg)
		}
	}

	// The value it would have carried is the one such a worker already assumes,
	// so omitting it changes nothing for either binary.
	var clientIdentity string
	for _, arg := range c.Args {
		if strings.HasPrefix(arg, "--atunnel-client-identity=") {
			clientIdentity = strings.TrimPrefix(arg, "--atunnel-client-identity=")
		}
	}
	if want := installdefaults.RouterSPIFFEID(installdefaults.SystemNamespace); clientIdentity != want {
		t.Errorf("--atunnel-client-identity=%s, want %s", clientIdentity, want)
	}
}

// TestBuildDeploymentApplyConfigWorkerPoolEnv asserts the worker reads its
// pool from the label the controller puts on the pod, so the usage records
// name the pool the pod belongs to.
func TestBuildDeploymentApplyConfigWorkerPoolEnv(t *testing.T) {
	d := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil)
	c := d.Spec.Template.Spec.Containers[0]
	var path string
	for _, e := range c.Env {
		if e.Name != nil && *e.Name == "WORKER_POOL_NAME" {
			path = *e.ValueFrom.FieldRef.FieldPath
		}
	}
	if want := "metadata.labels['" + workerPoolLabel + "']"; path != want {
		t.Errorf("WORKER_POOL_NAME field path = %q, want %q", path, want)
	}
	if _, ok := d.Spec.Template.Labels[workerPoolLabel]; !ok {
		t.Errorf("pod template has no %s label for WORKER_POOL_NAME to read", workerPoolLabel)
	}
}

// TestBuildDeploymentApplyConfigLogsExporter asserts OTEL_LOGS_EXPORTER
// reaches the worker container whenever it is set, with or without an endpoint,
// since the worker also exports through atelet's relay.
func TestBuildDeploymentApplyConfigLogsExporter(t *testing.T) {
	const endpoint = "http://collector.otel-system.svc:4317"
	for _, tt := range []struct {
		name string
		otel workerOTelSettings
		want string // "" means must not be set
	}{
		{"set with endpoint", workerOTelSettings{Endpoint: endpoint, LogsExporter: "otlp"}, "otlp"},
		{"unset keeps binary default", workerOTelSettings{Endpoint: endpoint}, ""},
		{"set without endpoint", workerOTelSettings{LogsExporter: "otlp"}, "otlp"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), tt.otel, WorkerPprofSettings{}, installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, nil).
				Spec.Template.Spec.Containers[0]
			got, ok := envByName(c.Env)["OTEL_LOGS_EXPORTER"]
			if ok != (tt.want != "") || (ok && got.value != tt.want) {
				t.Errorf("OTEL_LOGS_EXPORTER = %q (present %v), want %q", got.value, ok, tt.want)
			}
		})
	}
}

// worker gets preview features when the controller has them.
func TestBuildDeploymentPreview(t *testing.T) {
	check := func(t *testing.T, gates, want []string) {
		t.Helper()
		c := buildDeploymentApplyConfig(testWorkerPoolApplyConfig(nil), workerOTelSettings{}, WorkerPprofSettings{},
			installdefaults.SystemNamespace, installdefaults.AteletServiceAccount, installdefaults.RouterServiceAccount, egresspolicy.DNSEgressPolicyEnforceInAtunnel, gates).
			Spec.Template.Spec.Containers[0]
		var got []string
		for _, arg := range c.Args {
			if strings.HasPrefix(arg, "--preview") {
				got = append(got, arg)
			}
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("--preview args mismatch (-want +got):\n%s", diff)
		}
	}

	for _, tc := range []struct {
		name  string
		gates []string
		want  []string
	}{
		{name: "disabled", want: []string{"--preview="}},
		{name: "named", gates: []string{"Fake"}, want: []string{"--preview=Fake"}},
		{name: "ALL", gates: []string{"ALL"}, want: []string{"--preview=Fake,Phony"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gates := preview.NewForTestFake(t, []preview.Gate{"Fake", "Phony"}, tc.gates...)
			check(t, gates.Enabled(), tc.want)
		})
	}

	t.Run("unsorted", func(t *testing.T) {
		in := []string{"Phony", "Fake"}
		check(t, in, []string{"--preview=Fake,Phony"})
		if diff := cmp.Diff([]string{"Phony", "Fake"}, in); diff != "" {
			t.Errorf("input slice mutated (-want +got):\n%s", diff)
		}
	})
}

// TestWorkerPodTemplateGolden pins the rendered worker pod template, so a change
// to it shows up in review. A template change rolls WorkerPools on upgrade and
// rollback; see docs/reference/version-skew-policy.md and the upgrade-note label
// in docs/dev/release-notes.md.
func TestWorkerPodTemplateGolden(t *testing.T) {
	// What manifests/ate-install/ate-otel-config.yaml sets for a GKE install.
	installedOTel := workerOTelSettings{
		Endpoint: "http://opentelemetry-collector.gke-managed-otel.svc.cluster.local:4317",
	}
	populatedTemplate := &atev1.WorkerPoolPodTemplate{
		Labels:             map[string]atev1.WorkerPoolLabelValue{"team": "agents"},
		Annotations:        map[string]string{"example.com/owner": "agents"},
		NodeSelector:       map[string]string{"workload": "substrate"},
		PriorityClassName:  "interactive-workerpool",
		ServiceAccountName: ptr.To("substrate-worker"),
		Tolerations: []corev1.Toleration{{
			Key:      "dedicated",
			Operator: corev1.TolerationOpEqual,
			Value:    "workerpool",
			Effect:   corev1.TaintEffectNoSchedule,
		}},
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      "pool",
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"agents"},
					}},
				}},
			},
		},
		Resources: &corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		},
	}

	tests := []struct {
		name         string
		sandboxClass atev1.SandboxClass
		template     *atev1.WorkerPoolPodTemplate
		otel         workerOTelSettings
		goldenFile   string
	}{
		{
			name:         "gvisor",
			sandboxClass: atev1.SandboxClassGvisor,
			goldenFile:   "worker_pod_template_gvisor.golden.json",
		},
		{
			name:         "microvm",
			sandboxClass: atev1.SandboxClassMicroVM,
			goldenFile:   "worker_pod_template_microvm.golden.json",
		},
		{
			name:         "gvisor with install OTel and template",
			sandboxClass: atev1.SandboxClassGvisor,
			template:     populatedTemplate,
			otel:         installedOTel,
			goldenFile:   "worker_pod_template_gvisor_populated.golden.json",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			workerPool := testWorkerPoolApplyConfig(testCase.template)
			workerPool.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: testCase.sandboxClass}}
			deploymentConfig := buildDeploymentApplyConfig(
				workerPool,
				testCase.otel,
				WorkerPprofSettings{},
				installdefaults.SystemNamespace,
				installdefaults.AteletServiceAccount,
				installdefaults.RouterServiceAccount,
				egresspolicy.DNSEgressPolicyEnforceInAtunnel,
				nil,
			)

			renderedTemplate, err := json.MarshalIndent(deploymentConfig.Spec.Template, "", "  ")
			if err != nil {
				t.Fatalf("marshal rendered worker pod template: %v", err)
			}
			testgolden.Check(t, testCase.goldenFile, append(renderedTemplate, '\n'))
		})
	}
}
