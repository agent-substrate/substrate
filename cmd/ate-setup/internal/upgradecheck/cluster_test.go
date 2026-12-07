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

package upgradecheck

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	certsv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestCheckCluster(t *testing.T) {
	base := Check(Input{
		Source:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.2.3"},
		Target:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.3.0"},
		TargetRecordedSourceRelease: "v1.2.3",
		SelectedContext:             "prod",
	})
	tests := []struct {
		name     string
		workload Workload
		step     Step
		want     Decision
		wantText string
		wantNext Step
	}{
		{
			name: "ready", step: StepWorkerPools, want: Ready, wantNext: StepWorkerPools,
			workload: Workload{Kind: "DaemonSet", Namespace: "ate-system", Name: "atelet", Version: stateTarget, Rollout: stateDone},
		},
		{
			name: "source release", step: StepWorkerPools, want: Blocked, wantText: "still runs the source release",
			workload: Workload{Kind: "DaemonSet", Namespace: "ate-system", Name: "atelet", Version: stateSource, Rollout: stateDone},
		},
		{
			name: "rollout incomplete", step: StepWorkerPools, want: Blocked, wantText: "2/3 nodes updated",
			workload: Workload{Kind: "DaemonSet", Namespace: "ate-system", Name: "atelet", Version: stateTarget, Rollout: statePending, Detail: "2/3 nodes updated"},
		},
		{
			name: "paused", step: StepAPIServer, want: Blocked, wantText: "rollout is paused",
			workload: Workload{Kind: "Deployment", Namespace: "actors", Name: "pool", Version: stateTarget, Rollout: stateDone, Paused: true},
		},
		{
			name: "unidentified image", step: StepWorkerPools, want: Unknown, wantText: "target release",
			workload: Workload{Kind: "DaemonSet", Namespace: "ate-system", Name: "atelet", Version: stateUnknown, Rollout: stateDone},
		},
		{name: "sandboxconfig has no durable evidence", step: StepAteSystem, want: Unknown, wantText: "completed sandboxconfig step"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cluster := Cluster{RequestedStep: test.step}
			if test.workload.Name != "" {
				cluster.Prerequisites = []Workload{test.workload}
			}
			got := CheckCluster(base, cluster)
			if got.Decision != test.want {
				t.Errorf("Decision = %q, want %q", got.Decision, test.want)
			}
			text := strings.Join(append(got.Reasons, got.MissingEvidence...), "\n")
			if test.wantText != "" && !strings.Contains(text, test.wantText) {
				t.Errorf("evidence = %q, want text %q", text, test.wantText)
			}
			if got.NextStep != test.wantNext {
				t.Errorf("NextStep = %q, want %q", got.NextStep, test.wantNext)
			}
		})
	}
}

func TestValidateWorkerImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	tests := []struct {
		name    string
		class   string
		image   string
		wantErr string
	}{
		{name: "gvisor", class: "gvisor", image: "registry.example/substrate/ateworker-gvisor:v1.3.0@" + digest},
		{name: "microvm", class: "microvm", image: "registry.example/substrate/ateworker-microvm@" + digest},
		{name: "tag only", class: "gvisor", image: "registry.example/substrate/ateworker-gvisor:v1.3.0", wantErr: "not pinned"},
		{name: "short digest", class: "gvisor", image: "registry.example/substrate/ateworker-gvisor@sha256:abcd", wantErr: "not pinned"},
		{name: "wrong worker", class: "microvm", image: "registry.example/substrate/ateworker-gvisor@" + digest, wantErr: "requires ateworker-microvm"},
		{name: "unknown class", class: "kata", image: "registry.example/substrate/ateworker-kata@" + digest, wantErr: "not supported"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := validateWorkerImage(test.class, test.image)
			if test.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				if got != digest {
					t.Errorf("digest = %q, want %q", got, digest)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Errorf("error = %v, want text %q", err, test.wantErr)
			}
		})
	}
}

func TestObserveWorkerImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("b", 64)
	dynamic := fake.NewSimpleDynamicClient(runtime.NewScheme(), workerPool("actors", "pool-a", targetImage("ateworker-gvisor")))
	cluster := Cluster{RequestedStep: StepWorkerPools}
	ObserveWorkerImage(t.Context(), dynamic, "actors", "pool-a", "registry.example/substrate/ateworker-gvisor:v1.3.0@"+digest, &cluster)

	result := CheckCluster(validRecordResult(), cluster)
	if result.Decision != Ready {
		t.Fatalf("result = %#v, want ready", result)
	}
	if cluster.WorkerImage == nil || cluster.WorkerImage.State != "valid" || cluster.WorkerImage.Digest != digest {
		t.Errorf("WorkerImage = %#v, want valid with digest %s", cluster.WorkerImage, digest)
	}
}

func TestObserveWorkerImageNeedsThePool(t *testing.T) {
	cluster := Cluster{RequestedStep: StepWorkerPools}
	ObserveWorkerImage(t.Context(), fake.NewSimpleDynamicClient(runtime.NewScheme()), "actors", "missing", "image", &cluster)

	result := CheckCluster(validRecordResult(), cluster)
	if result.Decision != Unknown || !strings.Contains(strings.Join(result.MissingEvidence, "\n"), "WorkerPool actors/missing") {
		t.Errorf("result = %#v, want unknown WorkerPool", result)
	}
}

func TestObserveClusterChecksTheRequestedStepsPrerequisites(t *testing.T) {
	opts := ClusterOptions{
		Step:                    StepAPIServer,
		Namespace:               "ate-system",
		PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo:               "registry.example/substrate",
		SourceRelease:           "v1.2.3",
		TargetRelease:           "v1.3.0",
		TrustBundleNames:        testTrustBundleNames,
	}
	objects := []runtime.Object{
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", targetImage("podcertcontroller"), nil),
		readyDaemonSet("ate-system", "atelet", "atelet", targetImage("atelet")),
		readyDeployment("actors", "pool-a", "worker", targetImage("ateworker-gvisor"), map[string]string{"ate.dev/worker-pool": "pool-a"}),
	}
	objects = append(objects, trustBundleObjects()...)
	typed := kubefake.NewSimpleClientset(objects...)
	dynamic := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "ate.dev", Version: "v1", Resource: "workerpools"}: "WorkerPoolList",
	}, workerPool("actors", "pool-a", targetImage("ateworker-gvisor")))

	cluster := ObserveCluster(t.Context(), typed, dynamic, opts)
	if len(cluster.Prerequisites) != 3 {
		t.Fatalf("Prerequisites = %#v, want podcertificate-controller, atelet, and one WorkerPool", cluster.Prerequisites)
	}
	result := CheckCluster(validRecordResult(), cluster)
	if result.Decision != Ready || result.NextStep != StepAPIServer {
		t.Errorf("result = %#v, want ready for %s", result, StepAPIServer)
	}
}

func TestObserveClusterReportsPartialWorkerRollouts(t *testing.T) {
	opts := ClusterOptions{
		Step:                    StepAPIServer,
		Namespace:               "ate-system",
		PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo:               "registry.example/substrate",
		SourceRelease:           "v1.2.3",
		TargetRelease:           "v1.3.0",
		TrustBundleNames:        testTrustBundleNames,
	}
	pool := readyDeployment("actors", "pool-a", "worker", targetImage("ateworker-gvisor"), map[string]string{"ate.dev/worker-pool": "pool-a"})
	pool.Spec.Paused = true
	pool.Status.UpdatedReplicas = 0
	objects := []runtime.Object{
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", targetImage("podcertcontroller"), nil),
		readyDaemonSet("ate-system", "atelet", "atelet", targetImage("atelet")),
		pool,
	}
	objects = append(objects, trustBundleObjects()...)
	typed := kubefake.NewSimpleClientset(objects...)
	dynamic := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "ate.dev", Version: "v1", Resource: "workerpools"}: "WorkerPoolList",
	}, workerPool("actors", "pool-a", targetImage("ateworker-gvisor")))

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, dynamic, opts))
	if result.Decision != Blocked {
		t.Fatalf("Decision = %q, want %q", result.Decision, Blocked)
	}
	reasons := strings.Join(result.Reasons, "\n")
	for _, want := range []string{"rollout is paused", "replicas updated"} {
		if !strings.Contains(reasons, want) {
			t.Errorf("Reasons = %q, want text %q", reasons, want)
		}
	}
}

func TestObserveClusterWaitsForTheWorkerDeployment(t *testing.T) {
	opts := ClusterOptions{
		Step:                    StepAPIServer,
		Namespace:               "ate-system",
		PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo:               "registry.example/substrate",
		SourceRelease:           "v1.2.3",
		TargetRelease:           "v1.3.0",
		TrustBundleNames:        testTrustBundleNames,
	}
	sourceWorker := "registry.example/substrate/ateworker-gvisor:v1.2.3@sha256:old"
	objects := []runtime.Object{
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", targetImage("podcertcontroller"), nil),
		readyDaemonSet("ate-system", "atelet", "atelet", targetImage("atelet")),
		readyDeployment("actors", "pool-a", "worker", sourceWorker, map[string]string{"ate.dev/worker-pool": "pool-a"}),
	}
	objects = append(objects, trustBundleObjects()...)
	typed := kubefake.NewSimpleClientset(objects...)
	dynamic := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "ate.dev", Version: "v1", Resource: "workerpools"}: "WorkerPoolList",
	}, workerPool("actors", "pool-a", targetImage("ateworker-gvisor")))

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, dynamic, opts))
	if result.Decision != Blocked {
		t.Fatalf("Decision = %q, want %q", result.Decision, Blocked)
	}
	if reasons := strings.Join(result.Reasons, "\n"); !strings.Contains(reasons, "Deployment still has the source image") {
		t.Errorf("Reasons = %q, want the WorkerPool reconciliation lag", reasons)
	}
}

func TestObserveClusterDoesNotGuessAnUnidentifiedRelease(t *testing.T) {
	opts := ClusterOptions{
		Step:                    StepAtelet,
		Namespace:               "ate-system",
		PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo:               "registry.example/substrate",
		SourceRelease:           "v1.2.3",
		TargetRelease:           "v1.3.0",
		TrustBundleNames:        testTrustBundleNames,
	}
	objects := []runtime.Object{
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", "registry.example/substrate/podcertcontroller@sha256:abcd", nil),
	}
	objects = append(objects, trustBundleObjects()...)
	typed := kubefake.NewSimpleClientset(objects...)

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, nil, opts))
	if result.Decision != Unknown || !strings.Contains(strings.Join(result.MissingEvidence, "\n"), "target release") {
		t.Errorf("result = %#v, want unknown target release", result)
	}
}

func TestObserveClusterRequiresPublishedTrustBundles(t *testing.T) {
	opts := ClusterOptions{
		Step: StepAtelet, Namespace: "ate-system", PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo: "registry.example/substrate", SourceRelease: "v1.2.3", TargetRelease: "v1.3.0",
		TrustBundleNames: testTrustBundleNames,
	}
	typed := kubefake.NewSimpleClientset(
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", targetImage("podcertcontroller"), nil),
		&certsv1.ClusterTrustBundle{ObjectMeta: metav1.ObjectMeta{Name: "podidentity"}},
		&certsv1.ClusterTrustBundle{ObjectMeta: metav1.ObjectMeta{Name: "servicedns"}},
	)

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, nil, opts))
	if result.Decision != Blocked || !strings.Contains(strings.Join(result.Reasons, "\n"), "ClusterTrustBundle postgres is not published") {
		t.Errorf("result = %#v, want a missing trust-bundle blocker", result)
	}
}

func TestObserveClusterRequiresSkippedAtenetWorkloadsToBeGone(t *testing.T) {
	opts := ClusterOptions{
		Step: StepSandboxConfig, Namespace: "ate-system", PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo: "registry.example/substrate", SourceRelease: "v1.2.3", TargetRelease: "v1.3.0",
		TrustBundleNames: testTrustBundleNames, SkipAtenetRouter: true, SkipAtenetEgress: true,
	}
	objects := readyControlPlaneObjects()
	objects = append(objects,
		readyDeployment("ate-system", "atenet-router", "atenet-router", targetImage("atenet"), nil),
		readyDeployment("ate-system", "k8s-credential-provider", "k8s-credential-provider", targetImage("kubernetes-secrets"), nil),
	)
	typed := kubefake.NewSimpleClientset(objects...)

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, emptyWorkerPoolClient(), opts))
	if result.Decision != Blocked {
		t.Fatalf("Decision = %q, want %q", result.Decision, Blocked)
	}
	reasons := strings.Join(result.Reasons, "\n")
	for _, workload := range []string{"atenet-router still exists", "k8s-credential-provider still exists"} {
		if !strings.Contains(reasons, workload) {
			t.Errorf("Reasons = %q, want %q", reasons, workload)
		}
	}
}

func TestObserveClusterChecksTheKubernetesCredentialProvider(t *testing.T) {
	opts := ClusterOptions{
		Step: StepSandboxConfig, Namespace: "ate-system", PodCertificateNamespace: "podcertificate-controller-system",
		ImageRepo: "registry.example/substrate", SourceRelease: "v1.2.3", TargetRelease: "v1.3.0",
		TrustBundleNames: testTrustBundleNames, UseK8sCredentialProvider: true,
	}
	objects := readyControlPlaneObjects()
	objects = append(objects,
		readyDeployment("ate-system", "atenet-router", "atenet-router", targetImage("atenet"), nil),
		readyDeployment("ate-system", "atenet-egress", "ext-proc", targetImage("atenet"), nil),
		readyDeployment("ate-system", "k8s-credential-provider", "k8s-credential-provider", "registry.example/substrate/kubernetes-secrets:v1.2.3@sha256:old", nil),
	)
	typed := kubefake.NewSimpleClientset(objects...)

	result := CheckCluster(validRecordResult(), ObserveCluster(t.Context(), typed, emptyWorkerPoolClient(), opts))
	if result.Decision != Blocked || !strings.Contains(strings.Join(result.Reasons, "\n"), "k8s-credential-provider still runs the source release") {
		t.Errorf("result = %#v, want a source credential-provider blocker", result)
	}
}

func validRecordResult() Result {
	return Check(Input{
		Source:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.2.3"},
		Target:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.3.0"},
		TargetRecordedSourceRelease: "v1.2.3",
		SelectedContext:             "prod",
	})
}

func targetImage(name string) string {
	return "registry.example/substrate/" + name + ":v1.3.0@sha256:abcd"
}

func readyDeployment(namespace, name, container, image string, labels map[string]string) *appsv1.Deployment {
	replicas := int32(1)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels, Generation: 1},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: container, Image: image}}}},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1, ReadyReplicas: 1},
	}
}

func readyDaemonSet(namespace, name, container, image string) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Generation: 1},
		Spec: appsv1.DaemonSetSpec{
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.RollingUpdateDaemonSetStrategyType, RollingUpdate: &appsv1.RollingUpdateDaemonSet{MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: 1}}},
			Template:       corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: container, Image: image}}}},
		},
		Status: appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 1, UpdatedNumberScheduled: 1, NumberAvailable: 1},
	}
}

func workerPool(namespace, name, image string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ate.dev/v1",
		"kind":       "WorkerPool",
		"metadata":   map[string]any{"namespace": namespace, "name": name},
		"spec": map[string]any{
			"workerImage":    image,
			"sandboxClasses": []any{map[string]any{"name": "gvisor"}},
		},
	}}
}

var testTrustBundleNames = []string{"podidentity", "servicedns", "postgres"}

func trustBundleObjects() []runtime.Object {
	result := make([]runtime.Object, 0, len(testTrustBundleNames))
	for _, name := range testTrustBundleNames {
		result = append(result, &certsv1.ClusterTrustBundle{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	return result
}

func readyControlPlaneObjects() []runtime.Object {
	objects := []runtime.Object{
		readyDeployment("podcertificate-controller-system", "podcertificate-controller", "controller", targetImage("podcertcontroller"), nil),
		readyDaemonSet("ate-system", "atelet", "atelet", targetImage("atelet")),
		readyDeployment("ate-system", "ate-api-server", "ate-api-server", targetImage("ateapi"), nil),
		readyDeployment("ate-system", "ate-idp-server", "ate-idp-server", targetImage("ate-idp-server"), nil),
		readyDeployment("ate-system", "ate-controller", "ate-controller", targetImage("atecontroller"), nil),
	}
	return append(objects, trustBundleObjects()...)
}

func emptyWorkerPoolClient() *fake.FakeDynamicClient {
	return fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "ate.dev", Version: "v1", Resource: "workerpools"}: "WorkerPoolList",
	})
}
