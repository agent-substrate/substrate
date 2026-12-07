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
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/pkg/sandboxclass"
)

// Step is one manual step in the upgrade runbook.
type Step string

const (
	StepPodCertificateController Step = "podcertificate-controller"
	StepAtelet                   Step = "atelet"
	StepWorkerPools              Step = "worker-pools"
	StepAPIServer                Step = "apiserver"
	StepAteController            Step = "ate-controller"
	StepAtenet                   Step = "atenet"
	StepSandboxConfig            Step = "sandboxconfig"
	StepAteSystem                Step = "ate-system"
)

var validSteps = []Step{
	StepPodCertificateController,
	StepAtelet,
	StepWorkerPools,
	StepAPIServer,
	StepAteController,
	StepAtenet,
	StepSandboxConfig,
	StepAteSystem,
}

// ParseStep validates a runbook step name.
func ParseStep(value string) (Step, error) {
	step := Step(value)
	for _, candidate := range validSteps {
		if step == candidate {
			return step, nil
		}
	}
	return "", fmt.Errorf("unknown step %q (valid options: %s)", value, strings.Join(stepStrings(), ", "))
}

func stepStrings() []string {
	result := make([]string, len(validSteps))
	for i, step := range validSteps {
		result[i] = string(step)
	}
	return result
}

type evidenceState string

const (
	stateTarget  evidenceState = "target"
	stateSource  evidenceState = "source"
	stateUnknown evidenceState = "unknown"
	stateDone    evidenceState = "complete"
	statePending evidenceState = "incomplete"
)

// Workload is the live evidence for one prerequisite workload.
type Workload struct {
	Kind      string        `json:"kind"`
	Namespace string        `json:"namespace"`
	Name      string        `json:"name"`
	Image     string        `json:"image,omitempty"`
	Version   evidenceState `json:"version"`
	Rollout   evidenceState `json:"rollout"`
	Paused    bool          `json:"paused,omitempty"`
	Detail    string        `json:"detail,omitempty"`
}

// Cluster is the live evidence used for a requested runbook step.
type Cluster struct {
	RequestedStep   Step         `json:"requestedStep"`
	Prerequisites   []Workload   `json:"prerequisites,omitempty"`
	WorkerImage     *WorkerImage `json:"workerImage,omitempty"`
	Blockers        []string     `json:"blockers,omitempty"`
	MissingEvidence []string     `json:"missingEvidence,omitempty"`
}

// WorkerImage is the proposed image and the WorkerPool sandbox class it must
// implement.
type WorkerImage struct {
	WorkerPool   string `json:"workerPool"`
	SandboxClass string `json:"sandboxClass,omitempty"`
	Image        string `json:"image"`
	Digest       string `json:"digest,omitempty"`
	State        string `json:"state"`
	Detail       string `json:"detail,omitempty"`
}

// ClusterOptions selects the workloads and release references to inspect.
type ClusterOptions struct {
	Step                     Step
	Namespace                string
	PodCertificateNamespace  string
	ImageRepo                string
	SourceRelease            string
	TargetRelease            string
	TrustBundleNames         []string
	SkipAtenetRouter         bool
	SkipAtenetEgress         bool
	UseK8sCredentialProvider bool
}

// ObserveCluster reads only the workloads required before the requested step.
func ObserveCluster(ctx context.Context, typed kubernetes.Interface, dyn dynamic.Interface, opts ClusterOptions) Cluster {
	cluster := Cluster{RequestedStep: opts.Step}
	addDeployment := func(namespace, name, container, imageName string) {
		cluster.Prerequisites = append(cluster.Prerequisites,
			observeDeployment(ctx, typed, opts, namespace, name, container, imageName))
	}
	addDaemonSet := func(namespace, name, container, imageName string) {
		cluster.Prerequisites = append(cluster.Prerequisites,
			observeDaemonSet(ctx, typed, opts, namespace, name, container, imageName))
	}

	if opts.Step == StepPodCertificateController {
		return cluster
	}
	addDeployment(opts.PodCertificateNamespace, "podcertificate-controller", "controller", "podcertcontroller")
	observeTrustBundles(ctx, typed, opts.TrustBundleNames, &cluster)
	if opts.Step == StepAtelet {
		return cluster
	}
	addDaemonSet(opts.Namespace, "atelet", "atelet", "atelet")
	if opts.Step == StepWorkerPools {
		return cluster
	}
	cluster.Prerequisites = append(cluster.Prerequisites, observeWorkerPools(ctx, typed, dyn, opts)...)
	if opts.Step == StepAPIServer {
		return cluster
	}
	addDeployment(opts.Namespace, "ate-api-server", "ate-api-server", "ateapi")
	addDeployment(opts.Namespace, "ate-idp-server", "ate-idp-server", "ate-idp-server")
	if opts.Step == StepAteController {
		return cluster
	}
	addDeployment(opts.Namespace, "ate-controller", "ate-controller", "atecontroller")
	if opts.Step == StepAtenet {
		return cluster
	}
	if opts.SkipAtenetRouter {
		observeAbsentDeployment(ctx, typed, opts.Namespace, "atenet-router", &cluster)
	} else {
		addDeployment(opts.Namespace, "atenet-router", "atenet-router", "atenet")
	}
	if opts.SkipAtenetEgress {
		observeAbsentDeployment(ctx, typed, opts.Namespace, "atenet-egress", &cluster)
	} else {
		addDeployment(opts.Namespace, "atenet-egress", "ext-proc", "atenet")
	}
	if !opts.SkipAtenetEgress && opts.UseK8sCredentialProvider {
		addDeployment(opts.Namespace, "k8s-credential-provider", "k8s-credential-provider", "kubernetes-secrets")
	} else {
		observeAbsentDeployment(ctx, typed, opts.Namespace, "k8s-credential-provider", &cluster)
	}
	return cluster
}

// ObserveWorkerImage checks a proposed image against one live WorkerPool.
func ObserveWorkerImage(ctx context.Context, dyn dynamic.Interface, namespace, poolName, image string, cluster *Cluster) {
	evidence := &WorkerImage{WorkerPool: namespace + "/" + poolName, Image: image, State: "unknown"}
	cluster.WorkerImage = evidence
	pool, err := dyn.Resource(schema.GroupVersionResource{Group: "ate.dev", Version: "v1", Resource: "workerpools"}).Namespace(namespace).Get(ctx, poolName, metav1.GetOptions{})
	if err != nil {
		evidence.Detail = observationError(err)
		cluster.MissingEvidence = append(cluster.MissingEvidence, "WorkerPool "+evidence.WorkerPool+": "+evidence.Detail)
		return
	}
	classes, found, err := unstructured.NestedSlice(pool.Object, "spec", "sandboxClasses")
	if err != nil || !found || len(classes) != 1 {
		evidence.Detail = "sandbox class is not available"
		cluster.MissingEvidence = append(cluster.MissingEvidence, "WorkerPool "+evidence.WorkerPool+" sandbox class")
		return
	}
	class, ok := classes[0].(map[string]any)
	if !ok {
		evidence.Detail = "sandbox class is malformed"
		cluster.MissingEvidence = append(cluster.MissingEvidence, "WorkerPool "+evidence.WorkerPool+" sandbox class")
		return
	}
	evidence.SandboxClass, found, err = unstructured.NestedString(class, "name")
	if err != nil || !found || evidence.SandboxClass == "" {
		evidence.Detail = "sandbox class name is not available"
		cluster.MissingEvidence = append(cluster.MissingEvidence, "WorkerPool "+evidence.WorkerPool+" sandbox class")
		return
	}
	digest, err := validateWorkerImage(evidence.SandboxClass, image)
	if err != nil {
		evidence.State = "invalid"
		evidence.Detail = err.Error()
		cluster.Blockers = append(cluster.Blockers, "proposed worker image for "+evidence.WorkerPool+": "+err.Error())
		return
	}
	evidence.Digest = digest
	evidence.State = "valid"
}

func validateWorkerImage(class, image string) (string, error) {
	if !sandboxclass.Valid(class) {
		return "", fmt.Errorf("sandbox class %q is not supported", class)
	}
	digest, err := name.NewDigest(image)
	if err != nil {
		return "", fmt.Errorf("%q is not pinned by a valid sha256 digest: %w", image, err)
	}
	wantName := "ateworker-" + class
	if got := path.Base(digest.Context().RepositoryStr()); got != wantName {
		return "", fmt.Errorf("image %q is %s, but sandbox class %s requires %s", image, got, class, wantName)
	}
	return digest.DigestStr(), nil
}

func observeTrustBundles(ctx context.Context, typed kubernetes.Interface, names []string, cluster *Cluster) {
	for _, name := range names {
		if _, err := typed.CertificatesV1().ClusterTrustBundles().Get(ctx, name, metav1.GetOptions{}); err == nil {
			continue
		} else if _, betaErr := typed.CertificatesV1beta1().ClusterTrustBundles().Get(ctx, name, metav1.GetOptions{}); betaErr == nil {
			continue
		} else if apierrors.IsNotFound(err) && apierrors.IsNotFound(betaErr) {
			cluster.Blockers = append(cluster.Blockers, "ClusterTrustBundle "+name+" is not published")
		} else {
			cluster.MissingEvidence = append(cluster.MissingEvidence, "ClusterTrustBundle "+name+": "+errors.Join(err, betaErr).Error())
		}
	}
}

func observeAbsentDeployment(ctx context.Context, typed kubernetes.Interface, namespace, name string, cluster *Cluster) {
	_, err := typed.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		cluster.Blockers = append(cluster.Blockers, "Deployment "+namespace+"/"+name+" still exists")
	case apierrors.IsNotFound(err):
	default:
		cluster.MissingEvidence = append(cluster.MissingEvidence, "Deployment "+namespace+"/"+name+" absence: "+err.Error())
	}
}

func observeDeployment(ctx context.Context, typed kubernetes.Interface, opts ClusterOptions, namespace, name, container, imageName string) Workload {
	evidence := Workload{Kind: "Deployment", Namespace: namespace, Name: name, Version: stateUnknown, Rollout: stateUnknown}
	dep, err := typed.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		evidence.Detail = observationError(err)
		return evidence
	}
	evidence.Paused = dep.Spec.Paused
	evidence.Image = containerImage(dep.Spec.Template.Spec.Containers, container)
	evidence.Version = imageVersion(evidence.Image, opts, imageName)
	done, detail, err := kube.DeploymentRolloutStatus(dep)
	if err != nil {
		evidence.Rollout = statePending
		evidence.Detail = err.Error()
	} else if done {
		evidence.Rollout = stateDone
		evidence.Detail = detail
	} else {
		evidence.Rollout = statePending
		evidence.Detail = detail
	}
	return evidence
}

func observeDaemonSet(ctx context.Context, typed kubernetes.Interface, opts ClusterOptions, namespace, name, container, imageName string) Workload {
	evidence := Workload{Kind: "DaemonSet", Namespace: namespace, Name: name, Version: stateUnknown, Rollout: stateUnknown}
	ds, err := typed.AppsV1().DaemonSets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		evidence.Detail = observationError(err)
		return evidence
	}
	evidence.Image = containerImage(ds.Spec.Template.Spec.Containers, container)
	evidence.Version = imageVersion(evidence.Image, opts, imageName)
	done, detail, err := kube.DaemonSetRolloutStatus(ds)
	if err != nil {
		evidence.Rollout = statePending
		evidence.Detail = err.Error()
	} else if done {
		evidence.Rollout = stateDone
		evidence.Detail = detail
	} else {
		evidence.Rollout = statePending
		evidence.Detail = detail
	}
	return evidence
}

func observeWorkerPools(ctx context.Context, typed kubernetes.Interface, dyn dynamic.Interface, opts ClusterOptions) []Workload {
	deployments, err := typed.AppsV1().Deployments(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: "ate.dev/worker-pool"})
	if err != nil {
		return []Workload{{Kind: "Deployment", Name: "worker pools", Version: stateUnknown, Rollout: stateUnknown, Detail: observationError(err)}}
	}

	poolImages := map[string]string{}
	if dyn != nil {
		pools, listErr := dyn.Resource(schema.GroupVersionResource{Group: "ate.dev", Version: "v1", Resource: "workerpools"}).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		if listErr != nil {
			return []Workload{{Kind: "WorkerPool", Name: "worker pools", Version: stateUnknown, Rollout: stateUnknown, Detail: observationError(listErr)}}
		}
		for _, pool := range pools.Items {
			image, _, _ := unstructured.NestedString(pool.Object, "spec", "workerImage")
			poolImages[pool.GetNamespace()+"/"+pool.GetName()] = image
		}
	}

	result := make([]Workload, 0, len(deployments.Items))
	seen := map[string]bool{}
	for i := range deployments.Items {
		dep := &deployments.Items[i]
		evidence := deploymentEvidence(dep, opts, "worker", workerImageName(containerImage(dep.Spec.Template.Spec.Containers, "worker")))
		key := dep.Namespace + "/" + dep.Name
		seen[key] = true
		poolImage, hasPool := poolImages[key]
		if dyn != nil && !hasPool {
			evidence.Version = stateUnknown
			evidence.Detail = "WorkerPool not found"
		} else if hasPool && poolImage != evidence.Image {
			poolVersion := imageVersion(poolImage, opts, workerImageName(poolImage))
			if poolVersion == stateTarget && evidence.Version == stateSource {
				evidence.Rollout = statePending
				evidence.Detail = "WorkerPool has the target image but its Deployment still has the source image"
			} else {
				evidence.Version = stateUnknown
				evidence.Detail = "WorkerPool and Deployment images differ"
			}
		}
		result = append(result, evidence)
	}
	for key, image := range poolImages {
		if seen[key] {
			continue
		}
		namespace, name, _ := strings.Cut(key, "/")
		result = append(result, Workload{
			Kind: "Deployment", Namespace: namespace, Name: name, Image: image,
			Version: imageVersion(image, opts, workerImageName(image)), Rollout: stateUnknown,
			Detail: "not found",
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Namespace+"/"+result[i].Name < result[j].Namespace+"/"+result[j].Name
	})
	return result
}

func deploymentEvidence(dep *appsv1.Deployment, opts ClusterOptions, container, imageName string) Workload {
	evidence := Workload{
		Kind: "Deployment", Namespace: dep.Namespace, Name: dep.Name, Paused: dep.Spec.Paused,
		Image: containerImage(dep.Spec.Template.Spec.Containers, container), Version: stateUnknown, Rollout: stateUnknown,
	}
	evidence.Version = imageVersion(evidence.Image, opts, imageName)
	done, detail, err := kube.DeploymentRolloutStatus(dep)
	if err != nil {
		evidence.Rollout = statePending
		evidence.Detail = err.Error()
	} else if done {
		evidence.Rollout = stateDone
		evidence.Detail = detail
	} else {
		evidence.Rollout = statePending
		evidence.Detail = detail
	}
	return evidence
}

func containerImage(containers []corev1.Container, name string) string {
	for _, container := range containers {
		if container.Name == name {
			return container.Image
		}
	}
	return ""
}

func imageVersion(image string, opts ClusterOptions, imageName string) evidenceState {
	if opts.ImageRepo == "" || imageName == "" || image == "" {
		return stateUnknown
	}
	base := strings.TrimSuffix(opts.ImageRepo, "/") + "/" + imageName + ":"
	if imageHasTag(image, base+opts.TargetRelease) {
		return stateTarget
	}
	if imageHasTag(image, base+opts.SourceRelease) {
		return stateSource
	}
	return stateUnknown
}

func imageHasTag(image, tagged string) bool {
	return image == tagged || strings.HasPrefix(image, tagged+"@sha256:")
}

func workerImageName(image string) string {
	withoutDigest, _, _ := strings.Cut(image, "@")
	lastSlash := strings.LastIndexByte(withoutDigest, '/')
	nameAndTag := withoutDigest[lastSlash+1:]
	name, _, found := strings.Cut(nameAndTag, ":")
	if !found || (name != "ateworker-gvisor" && name != "ateworker-microvm") {
		return ""
	}
	return name
}

func observationError(err error) string {
	if apierrors.IsNotFound(err) {
		return "not found"
	}
	return err.Error()
}
