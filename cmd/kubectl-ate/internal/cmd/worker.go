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

package cmd

import (
	"context"
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/hardware"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
)

var (
	getWorkerNamespaceFlag string
	getWorkerAtespaceFlag  string
	getWorkerSelectorFlag  string
	getWorkerClassFlag     string
	topWorkerNamespaceFlag string
	topWorkerAtespaceFlag  string
	topWorkerSelectorFlag  string
	topWorkerClassFlag     string
)

var getWorkersCmd = &cobra.Command{
	Use:     "worker [worker-name ...]",
	Aliases: []string{"workers"},
	Short:   "List all workers or get one or more workers",
	Long: `List all workers or get one or more workers.

Workers are global objects; listing or getting workers requires global viewer
permission. The -a/--atespace flag filters the global list to workers hosting
actors in that atespace and does not grant tenant access.`,
	Args: cobra.ArbitraryArgs,
	RunE: runGetWorkers,
}

var topWorkersCmd = &cobra.Command{
	Use:     "worker",
	Aliases: []string{"workers"},
	Short:   "Display resource (CPU/Memory) usage of workers",
	Long: `Display resource (CPU/Memory) usage of workers.

Workers are global objects; viewing worker resource usage requires global
viewer permission. The -a/--atespace flag filters the global list to workers
hosting actors in that atespace and does not grant tenant access.`,
	Args: noArgs(""),
	RunE: runTopWorkers,
}

// WorkerLister abstracts ListWorkers RPC calls.
type WorkerLister interface {
	ListWorkers(ctx context.Context, req *ateapi.ListWorkersRequest, opts ...grpc.CallOption) (*ateapi.ListWorkersResponse, error)
}

// ActorLister abstracts ListActors RPC calls, which is how the worker commands
// resolve an atespace filter.
type ActorLister interface {
	ListActors(ctx context.Context, req *ateapi.ListActorsRequest, opts ...grpc.CallOption) (*ateapi.ListActorsResponse, error)
}

// WorkerGetter abstracts GetWorker RPC calls.
type WorkerGetter interface {
	GetWorker(ctx context.Context, req *ateapi.GetWorkerRequest, opts ...grpc.CallOption) (*ateapi.Worker, error)
}

// workersHostingAtespace names the Workers hosting an Actor in atespace. Asked
// of the Actors, because a Worker listing reports how full each Worker is, not
// which Actors it holds.
func workersHostingAtespace(ctx context.Context, lister ActorLister, atespace string) (map[string]bool, error) {
	hosting := map[string]bool{}
	pageToken := ""
	for {
		resp, err := lister.ListActors(ctx, &ateapi.ListActorsRequest{
			Options:  &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken},
			Atespace: atespace,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to list actors in atespace %q: %w", atespace, err)
		}
		for _, actor := range resp.GetActors() {
			if name := actor.GetStatus().GetWorkerAssignment().GetWorker().GetName(); name != "" {
				hosting[name] = true
			}
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return hosting, nil
		}
	}
}

// listAllWorkers pages through ListWorkers and returns all workers.
func listAllWorkers(ctx context.Context, lister WorkerLister, atespace string) ([]*ateapi.Worker, error) {
	var workers []*ateapi.Worker
	pageToken := ""
	for {
		resp, err := lister.ListWorkers(ctx, &ateapi.ListWorkersRequest{
			Options: &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken},
		})
		if err != nil {
			if atespace != "" && status.Code(err) == codes.PermissionDenied {
				return nil, fmt.Errorf("failed to list workers: %w (workers are global objects; -a/--atespace filters the global list and requires global viewer permission)", err)
			}
			return nil, fmt.Errorf("failed to list workers: %w", err)
		}
		workers = append(workers, resp.GetWorkers()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	return workers, nil
}

// filterWorkers filters workers by Kubernetes namespace, assigned-actor
// atespace, worker pool label selector, and sandbox class. Empty values match
// everything; an atespace filter only matches workers with an assigned actor.
func filterWorkers(ctx context.Context, actors ActorLister, workers []*ateapi.Worker, namespace, atespace, selector, sandboxClass string) ([]*ateapi.Worker, error) {
	var labelSel labels.Selector
	if selector != "" {
		var err error
		labelSel, err = labels.Parse(selector)
		if err != nil {
			return nil, fmt.Errorf("invalid label selector %q: %w", selector, err)
		}
	}
	// A worker matches an atespace filter if any actor it hosts is in that
	// atespace; an idle worker hosts none and so matches nothing.
	var hostingAtespace map[string]bool
	if atespace != "" {
		var err error
		if hostingAtespace, err = workersHostingAtespace(ctx, actors, atespace); err != nil {
			return nil, err
		}
	}

	var filtered []*ateapi.Worker
	for _, w := range workers {
		if namespace != "" && w.GetWorkerNamespace() != namespace {
			continue
		}
		if hostingAtespace != nil && !hostingAtespace[w.GetMetadata().GetName()] {
			continue
		}
		if labelSel != nil && !labelSel.Matches(labels.Set(w.GetLabels())) {
			continue
		}
		if sandboxClass != "" && hardware.SandboxClass(w.GetStatus()) != sandboxClass {
			continue
		}
		filtered = append(filtered, w)
	}
	return filtered, nil
}

// GetWorkersRunner executes the get workers command logic.
type GetWorkersRunner struct {
	workerLister WorkerLister
	workerGetter WorkerGetter
	actorLister  ActorLister
	names        []string
	namespace    string
	atespace     string
	selector     string
	sandboxClass string
	outputFmt    string
	out          io.Writer
}

func (r *GetWorkersRunner) Run(ctx context.Context) error {
	if len(r.names) > 0 {
		if err := validateWorkerFlags(r.names, r.namespace, r.atespace, r.selector, r.sandboxClass); err != nil {
			return err
		}
		workers := make([]*ateapi.Worker, 0, len(r.names))
		for _, name := range r.names {
			worker, err := r.workerGetter.GetWorker(ctx, &ateapi.GetWorkerRequest{Worker: &ateapi.ObjectRef{Name: name}})
			if err != nil {
				return fmt.Errorf("failed to get worker %q: %w", name, err)
			}
			workers = append(workers, worker)
		}
		if len(workers) == 1 {
			return printer.PrintWorkerTo(r.out, workers[0], r.outputFmt)
		}
		return printer.PrintWorkersTo(r.out, workers, r.outputFmt)
	}

	workers, err := listAllWorkers(ctx, r.workerLister, r.atespace)
	if err != nil {
		return err
	}
	filtered, err := filterWorkers(ctx, r.actorLister, workers, r.namespace, r.atespace, r.selector, r.sandboxClass)
	if err != nil {
		return err
	}
	return printer.PrintWorkersTo(r.out, filtered, r.outputFmt)
}

func validateWorkerFlags(names []string, namespace, atespace, selector, sandboxClass string) error {
	if len(names) > 0 {
		switch {
		case namespace != "":
			return usageErrorf("-n/--namespace cannot be used when getting workers by name")
		case atespace != "":
			return usageErrorf("-a/--atespace cannot be used when getting workers by name")
		case selector != "":
			return usageErrorf("-l/--selector cannot be used when getting workers by name")
		case sandboxClass != "":
			return usageErrorf("--sandbox-class cannot be used when getting workers by name")
		}
	}
	if selector != "" {
		if _, err := labels.Parse(selector); err != nil {
			return usageErrorf("invalid label selector %q: %w", selector, err)
		}
	}
	return nil
}

func runGetWorkers(cmd *cobra.Command, args []string) error {
	if err := validateWorkerFlags(args, getWorkerNamespaceFlag, getWorkerAtespaceFlag, getWorkerSelectorFlag, getWorkerClassFlag); err != nil {
		return err
	}

	apiClient, err := newAPIClient(cmd)
	if err != nil {
		return fmt.Errorf("failed to connect to ate-api-server: %w", err)
	}
	defer apiClient.Close()

	runner := &GetWorkersRunner{
		workerLister: apiClient,
		workerGetter: apiClient,
		actorLister:  apiClient,
		names:        args,
		namespace:    getWorkerNamespaceFlag,
		atespace:     getWorkerAtespaceFlag,
		selector:     getWorkerSelectorFlag,
		sandboxClass: getWorkerClassFlag,
		outputFmt:    outputFmt,
		out:          cmd.OutOrStdout(),
	}
	return runner.Run(cmd.Context())
}

// PodMetricsLister abstracts fetching Kubernetes pod metrics.
type PodMetricsLister interface {
	ListPodMetrics(ctx context.Context, namespace string, opts metav1.ListOptions) ([]metricsv1beta1.PodMetrics, error)
}

type k8sPodMetricsLister struct {
	metricsClient metricsclient.Interface
}

func (l *k8sPodMetricsLister) ListPodMetrics(ctx context.Context, namespace string, opts metav1.ListOptions) ([]metricsv1beta1.PodMetrics, error) {
	list, err := l.metricsClient.MetricsV1beta1().PodMetricses(namespace).List(ctx, opts)
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

// TopWorkersRunner executes the top workers resource utilization command logic.
type TopWorkersRunner struct {
	workerLister     WorkerLister
	actorLister      ActorLister
	podMetricsLister PodMetricsLister
	namespace        string
	atespace         string
	selector         string
	sandboxClass     string
	outputFmt        string
	out              io.Writer
	stderr           io.Writer
}

func (r *TopWorkersRunner) Run(ctx context.Context) error {
	allWorkers, err := listAllWorkers(ctx, r.workerLister, r.atespace)
	if err != nil {
		return err
	}
	filtered, err := filterWorkers(ctx, r.actorLister, allWorkers, r.namespace, r.atespace, r.selector, r.sandboxClass)
	if err != nil {
		return err
	}

	metricsMap := make(map[string]metricsv1beta1.PodMetrics)
	metricsUnavailable := false
	if r.podMetricsLister != nil {
		podMetricsList, err := r.podMetricsLister.ListPodMetrics(ctx, r.namespace, metav1.ListOptions{})
		if err != nil {
			vlogf(r.stderr, vBasic, "Failed to list pod metrics (CPU/memory will be unavailable): %v", err)
			metricsUnavailable = true
		} else {
			for _, pm := range podMetricsList {
				key := pm.Namespace + "/" + pm.Name
				metricsMap[key] = pm
			}
		}
	} else {
		metricsUnavailable = true
	}

	var items []*printer.WorkerTopItem
	for _, w := range filtered {
		ns := w.GetWorkerNamespace()
		podName := w.GetWorkerPod()
		pool := w.GetWorkerPool()

		cpuStr := "metrics unavailable"
		memStr := "metrics unavailable"

		if !metricsUnavailable {
			key := ns + "/" + podName
			if pm, ok := metricsMap[key]; ok {
				cpuStr, memStr = extractContainerUsage(pm, r.stderr)
			} else {
				vlogf(r.stderr, vBasic, "No pod metrics returned for worker pod %s", key)
			}
		}

		items = append(items, &printer.WorkerTopItem{
			Pod:       podName,
			Pool:      pool,
			Class:     hardware.SandboxClass(w.GetStatus()),
			Status:    printer.WorkerOccupancy(w),
			CPU:       cpuStr,
			Memory:    memStr,
			Namespace: ns,
		})
	}

	return printer.PrintWorkerTopTo(r.out, items, r.outputFmt)
}

func extractContainerUsage(pm metricsv1beta1.PodMetrics, stderr io.Writer) (string, string) {
	var cpuQuant, memQuant *resource.Quantity
	for _, c := range pm.Containers {
		if c.Name == "worker" {
			cpu := c.Usage[corev1.ResourceCPU]
			mem := c.Usage[corev1.ResourceMemory]
			cpuQuant = &cpu
			memQuant = &mem
			break
		}
	}
	if cpuQuant == nil && len(pm.Containers) > 0 {
		vlogf(stderr, vFlow, "Container \"worker\" not found in pod metrics for %s/%s; summing all %d container(s)",
			pm.Namespace, pm.Name, len(pm.Containers))
		var totalCPU, totalMem resource.Quantity
		for _, c := range pm.Containers {
			totalCPU.Add(c.Usage[corev1.ResourceCPU])
			totalMem.Add(c.Usage[corev1.ResourceMemory])
		}
		cpuQuant = &totalCPU
		memQuant = &totalMem
	}
	if cpuQuant == nil || memQuant == nil {
		return "metrics unavailable", "metrics unavailable"
	}

	cpuStr := fmt.Sprintf("%dm", cpuQuant.MilliValue())
	memBytes := memQuant.Value()
	memStr := fmt.Sprintf("%dMi", memBytes/(1024*1024))
	return cpuStr, memStr
}

func runTopWorkers(cmd *cobra.Command, args []string) error {
	if err := validateWorkerFlags(nil, topWorkerNamespaceFlag, topWorkerAtespaceFlag, topWorkerSelectorFlag, topWorkerClassFlag); err != nil {
		return err
	}

	apiClient, err := newAPIClient(cmd)
	if err != nil {
		return fmt.Errorf("failed to connect to ate-api-server: %w", err)
	}
	defer apiClient.Close()

	var metricsLister PodMetricsLister
	metricsClient, err := ateclient.NewMetricsClientset(kubeconfig, k8sContext)
	if err != nil {
		vlogf(cmd.ErrOrStderr(), vBasic, "Failed to create Kubernetes metrics client (CPU/memory will be unavailable): %v", err)
	} else {
		metricsLister = &k8sPodMetricsLister{metricsClient: metricsClient}
	}

	runner := &TopWorkersRunner{
		workerLister:     apiClient,
		actorLister:      apiClient,
		podMetricsLister: metricsLister,
		namespace:        topWorkerNamespaceFlag,
		atespace:         topWorkerAtespaceFlag,
		selector:         topWorkerSelectorFlag,
		sandboxClass:     topWorkerClassFlag,
		outputFmt:        outputFmt,
		out:              cmd.OutOrStdout(),
		stderr:           cmd.ErrOrStderr(),
	}

	return runner.Run(cmd.Context())
}

func init() {
	getWorkersCmd.Flags().StringVarP(&getWorkerNamespaceFlag, "namespace", "n", "", "scope output to a specific Kubernetes namespace")
	getWorkersCmd.Flags().StringVarP(&getWorkerAtespaceFlag, "atespace", "a", "", "filter worker pods hosting actors in a specific atespace (requires global viewer)")
	getWorkersCmd.Flags().StringVarP(&getWorkerSelectorFlag, "selector", "l", "", "filter by worker pool labels")
	getWorkersCmd.Flags().StringVar(&getWorkerClassFlag, "sandbox-class", "", "filter by sandbox class (e.g. gvisor, microvm)")
	getCmd.AddCommand(getWorkersCmd)

	topWorkersCmd.Flags().StringVarP(&topWorkerNamespaceFlag, "namespace", "n", "", "scope output to a specific Kubernetes namespace")
	topWorkersCmd.Flags().StringVarP(&topWorkerAtespaceFlag, "atespace", "a", "", "filter worker pods hosting actors in a specific atespace (requires global viewer)")
	topWorkersCmd.Flags().StringVarP(&topWorkerSelectorFlag, "selector", "l", "", "filter by worker pool labels")
	topWorkersCmd.Flags().StringVar(&topWorkerClassFlag, "sandbox-class", "", "filter by sandbox class (e.g. gvisor, microvm)")
	topCmd.AddCommand(topWorkersCmd)
}
