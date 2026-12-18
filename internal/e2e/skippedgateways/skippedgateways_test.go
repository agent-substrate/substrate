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

// Package skippedgateways is the suite for a new install without one of the
// built-in gateways, the one E2E_SKIPPED_GATEWAY names. It reads the cluster:
// the install has no object of that gateway's manifests, and ate-api-server
// grants the gateway's role to no client. It starts no actor.
//
// The suite expects the install of
// .github/scripts/skipped-gateways-e2e/install.sh. It fails on an install with
// both gateways, so it lives outside internal/e2e/suites. It also fails on a
// cluster that had the gateway before: ate-setup keeps the gateway's
// NetworkPolicy when it deletes the gateway. From this checkout, on a new kind
// cluster:
//
//	.github/scripts/skipped-gateways-e2e/install.sh atenet-egress
//	E2E_SKIPPED_GATEWAY=atenet-egress hack/run-e2e-kind.sh ./internal/e2e/skippedgateways
package skippedgateways

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/internal/e2e"
)

const skippedGatewayEnv = "E2E_SKIPPED_GATEWAY"

// gateway is what the suite expects of an install without one gateway.
type gateway struct {
	name string
	// skippedFiles are the manifests of the gateway's objects, as paths from the
	// repository root.
	skippedFiles []string
	// skippedObjects are the gateway's other objects, as kubectl names
	// them. They are in the system namespace.
	skippedObjects []string
	flags          []apiServerFlag
}

// apiServerFlag is an ate-api-server flag, with the arguments that pass it in
// an install without the gateway. No argument means the flag is left out.
type apiServerFlag struct {
	name string
	want []string
}

var gateways = []gateway{{
	name: "atenet-egress",
	// The bundled credential provider and the CA Secret go with the gateway.
	skippedFiles: []string{
		"manifests/ate-install/atenet-egress.yaml",
		"manifests/egress-credential-injection/k8s-credential-provider.yaml",
		"manifests/egress-credential-injection/namespace-policy.yaml",
	},
	skippedObjects: []string{
		// ate-system-networkpolicies.yaml also holds the NetworkPolicies of
		// other workloads.
		"networkpolicy/atenet-egress",
		// ate-setup generates the Secret.
		"secret/egress-mitm-ca-pool",
	},
	flags: []apiServerFlag{
		// The empty value replaces the default ID, so no client holds the
		// role of the egress gateway.
		{name: "--egress-gateway-spiffe-id", want: []string{"--egress-gateway-spiffe-id="}},
		// Omitted: the Deployment does not pass this flag.
		{name: "--default-egress-gateway-address"},
	},
}, {
	name:           "atenet-router",
	skippedFiles:   []string{"manifests/ate-install/atenet-router.yaml"},
	skippedObjects: []string{"networkpolicy/atenet-router"},
	flags: []apiServerFlag{
		{name: "--ingress-router-spiffe-id", want: []string{"--ingress-router-spiffe-id="}},
	},
}}

func TestSkippedGateway(t *testing.T) {
	t.Parallel()
	gw := skippedGateway(t)
	ctx := context.Background()

	t.Run("objects", func(t *testing.T) {
		t.Parallel()
		root, err := e2e.FindRepoRoot()
		if err != nil {
			t.Fatalf("FindRepoRoot: %v", err)
		}
		var got []string
		for _, file := range gw.skippedFiles {
			got = append(got, kubectlGet(t, "--ignore-not-found", "-f", filepath.Join(root, file))...)
		}
		for _, object := range gw.skippedObjects {
			got = append(got, kubectlGet(t, "--ignore-not-found", "-n", e2e.SystemNamespace(), object)...)
		}
		// A new install without the gateway has none of its objects.
		var want []string
		if !slices.Equal(got, want) {
			t.Errorf("the install has %q of %s, want %q", got, gw.name, want)
		}
	})
	t.Run("ate-api-server arguments", func(t *testing.T) {
		t.Parallel()
		args := apiServerArgs(ctx, t)
		for _, flag := range gw.flags {
			if got := argsOf(args, flag.name); !slices.Equal(got, flag.want) {
				t.Errorf("Deployment ate-api-server passes %s as %q, want %q; arguments: %q", flag.name, got, flag.want, args)
			}
		}
	})
}

func skippedGateway(t *testing.T) gateway {
	t.Helper()
	got := os.Getenv(skippedGatewayEnv)
	var names []string
	for _, gw := range gateways {
		if gw.name == got {
			return gw
		}
		names = append(names, gw.name)
	}
	t.Fatalf("%s=%q, want one of %q: the gateway that the install under test left out", skippedGatewayEnv, got, names)
	return gateway{}
}

// kubectlGet returns the objects that kubectl get finds for args, as kubectl
// names them. It reads the cluster of the typed clients. It fails the test if
// kubectl fails.
func kubectlGet(t *testing.T, args ...string) []string {
	t.Helper()
	args = append([]string{"get", "-o", "name"}, args...)
	if e2e.KubeContext != "" {
		args = append([]string{"--context=" + e2e.KubeContext}, args...)
	}
	if e2e.KubeConfig != "" {
		args = append([]string{"--kubeconfig=" + e2e.KubeConfig}, args...)
	}
	return strings.Fields(string(e2e.RunCmdOutput(t, nil, "kubectl", args...)))
}

func apiServerArgs(ctx context.Context, t *testing.T) []string {
	t.Helper()
	name := e2e.ResourceName("ate-api-server")
	dep, err := e2e.GetClients().K8s.AppsV1().Deployments(e2e.SystemNamespace()).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get Deployment %s: %v", name, err)
	}
	for _, container := range dep.Spec.Template.Spec.Containers {
		if container.Name == "ate-api-server" {
			return container.Args
		}
	}
	t.Fatalf("Deployment %s has no container ate-api-server", name)
	return nil
}

// argsOf returns the arguments of args that pass flag.
func argsOf(args []string, flag string) []string {
	var passed []string
	for _, arg := range args {
		if arg == flag || strings.HasPrefix(arg, flag+"=") {
			passed = append(passed, arg)
		}
	}
	return passed
}
