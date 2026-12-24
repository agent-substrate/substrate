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

// Package byoingress is the suite for an install without atenet-router. It
// runs atenet-router from the product manifest in another namespace, under
// another name and ServiceAccount, and checks that this router serves an
// actor.
//
// The suite expects an install that gives the ServiceAccount byo-router of
// the namespace ate-e2e-byo-router the role ingress_router, and that names it
// as the ingress client of the workers. It fails on any other install, so it
// lives outside internal/e2e/suites.
package byoingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

const (
	routerNamespace = "ate-e2e-byo-router"
	// routerName names the Deployment, the Service and the ServiceAccount of
	// the router in routerNamespace.
	routerName = "byo-router"

	counterBody  = "preserved memory count:"
	pollInterval = time.Second
	pollTimeout  = 90 * time.Second
)

// TestRouterInAnotherNamespaceServesActor runs a copy of atenet-router as the
// ingress router of an install without atenet-router. It checks that the copy
// serves a new actor. ate-api-server saves a new actor as suspended, so the
// first request also makes the copy resume it.
func TestRouterInAnotherNamespaceServesActor(t *testing.T) {
	// RouterClient and AdmitIngressRouter read the router from these variables.
	t.Setenv(e2e.IngressRouterNamespaceEnv, routerNamespace)
	t.Setenv(e2e.IngressRouterServiceEnv, routerName)
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	f := e2e.SubstrateCounterFixture()

	// The test leaves the namespace and the NetworkPolicy in each case, so
	// that other ingress tests can go through the router copy. The next run
	// deletes the namespace at its start.
	newRouterNamespace(t, ctx, k8s)
	e2e.AdmitIngressRouter(t, ctx, k8s, f.PoolNamespace)
	e2e.DeployIngressRouter(t, ctx, clients, e2e.IngressRouter{Namespace: routerNamespace, Name: routerName, ServiceAccount: routerName})

	name := fmt.Sprintf("byo-router-%d", time.Now().UnixNano())
	actor := &ateapi.ObjectRef{Atespace: f.Atespace, Name: name}
	_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: f.Atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: f.Atespace, Name: f.Name},
	}})
	if err != nil {
		t.Fatalf("CreateActor %s/%s from %s/%s: %v (deploy the fixture with %s)", f.Atespace, name, f.Atespace, f.Name, err, f.DeployWith)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: actor})
		_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: actor})
	})

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()
	ref := resources.ActorRef{Atespace: f.Atespace, Name: name}

	// A NetworkPolicy engine can drop the router copy for seconds after the
	// policies admit it, so the request is polled.
	errNoRole := errors.New("status 403")
	last := "no attempt"
	err = wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(context.Context) (bool, error) {
		resp, err := rc.Get(ctx, ref, "/")
		if err != nil {
			last = fmt.Sprintf("error %v", err)
			return false, nil
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		last = fmt.Sprintf("status %d, body %q, read error %v", resp.StatusCode, body, err)
		if resp.StatusCode == http.StatusForbidden {
			return false, errNoRole
		}
		return err == nil && resp.StatusCode == http.StatusOK && strings.Contains(string(body), counterBody), nil
	})
	if errors.Is(err, errNoRole) {
		t.Fatal("status 403 through the router copy: its ID lacks the role ingress_router")
	}
	if err != nil {
		t.Fatalf("no 200 with %q through the router copy in %v, last attempt: %s", counterBody, pollTimeout, last)
	}
}

// newRouterNamespace deletes routerNamespace of an earlier run, waits until
// it is gone, and creates it with the label that opens ate-api-server to it.
func newRouterNamespace(t *testing.T, ctx context.Context, k8s kubernetes.Interface) {
	t.Helper()
	namespaces := k8s.CoreV1().Namespaces()
	if err := namespaces.Delete(ctx, routerNamespace, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("deleting the namespace %s of an earlier run: %v", routerNamespace, err)
	}
	err := wait.PollUntilContextTimeout(ctx, pollInterval, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := namespaces.Get(ctx, routerNamespace, metav1.GetOptions{})
		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		t.Fatalf("waiting for the namespace %s of an earlier run to go: %v", routerNamespace, err)
	}
	labels := map[string]string{e2e.NamespaceLabel: "true", "ate.dev/api-access": "true"}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: routerNamespace, Labels: labels}}
	if _, err := namespaces.Create(ctx, namespace, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the namespace %s: %v", routerNamespace, err)
	}
}

// TestProxyActorThroughRouterCopy reaches a port of a new actor with the
// dialer of kubectl ate proxy actor, through the router copy that
// TestRouterInAnotherNamespaceServesActor leaves.
func TestProxyActorThroughRouterCopy(t *testing.T) {
	// NewRouterDialer reads the router from these variables.
	t.Setenv(ateclient.RouterNamespaceEnv, routerNamespace)
	t.Setenv(ateclient.RouterServiceEnv, routerName)
	ctx := t.Context()
	clients := e2e.GetClients()
	f := e2e.SubstrateCounterFixture()
	// The counter answers on a second port, which only a CONNECT tunnel reaches.
	const extraPort, extraBody = 9090, "hello from extra port 9090"

	if _, err := clients.K8s.CoreV1().Services(routerNamespace).Get(ctx, routerName, metav1.GetOptions{}); err != nil {
		t.Fatalf("reading the Service %s/%s of the router copy, which TestRouterInAnotherNamespaceServesActor deploys: %v", routerNamespace, routerName, err)
	}

	name := fmt.Sprintf("byo-proxy-%d", time.Now().UnixNano())
	actor := &ateapi.ObjectRef{Atespace: f.Atespace, Name: name}
	_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: f.Atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: f.Atespace, Name: f.Name},
	}})
	if err != nil {
		t.Fatalf("CreateActor %s/%s from %s/%s: %v (deploy the fixture with %s)", f.Atespace, name, f.Atespace, f.Name, err, f.DeployWith)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: actor})
		_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: actor})
	})

	dialer, err := ateclient.NewRouterDialer(ctx, e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("NewRouterDialer: %v", err)
	}
	ref := resources.ActorRef{Atespace: f.Atespace, Name: name}
	// Each request gets its own tunnel, as each local connection of the command does.
	client := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialActor(ctx, ref, extraPort)
			},
		},
	}

	// The first request resumes the actor, so the request is polled.
	last := "no attempt"
	err = wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(ctx context.Context) (bool, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+name+"/", nil)
		if err != nil {
			return false, err
		}
		resp, err := client.Do(req)
		if err != nil {
			last = fmt.Sprintf("error %v", err)
			return false, nil
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		last = fmt.Sprintf("status %d, body %q, read error %v", resp.StatusCode, body, err)
		return err == nil && resp.StatusCode == http.StatusOK && strings.Contains(string(body), extraBody), nil
	})
	if err != nil {
		t.Fatalf("no 200 with %q from port %d through the router copy in %v, last attempt: %s", extraBody, extraPort, pollTimeout, last)
	}
}
