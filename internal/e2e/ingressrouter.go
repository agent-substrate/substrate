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
	"errors"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

// IngressRouter names a router copy: atenet-router from the product
// manifest, in a namespace other than the system namespace.
type IngressRouter struct {
	// Namespace holds the copy. It must exist and carry the label
	// ate.dev/api-access=true, which opens ate-api-server to it.
	Namespace string
	// Name is the name of the Deployment and the Service, the value of the
	// Deployment's three app labels, and the value of the Service selector.
	// It is also the value of the app label of the ServiceAccount.
	Name string
	// ServiceAccount is the identity of the copy: the name of its ServiceAccount.
	ServiceAccount string
}

// ingressRouterObjects holds the objects of one copy.
type ingressRouterObjects struct {
	ServiceAccount *corev1.ServiceAccount
	EnvoyConfig    *corev1.ConfigMap
	Deployment     *appsv1.Deployment
	Service        *corev1.Service
}

// ingressRouterManifest is the product manifest of atenet-router, under the repo root.
const ingressRouterManifest = "manifests/ate-install/atenet-router.yaml"

// renderIngressRouter returns the objects of the product manifest
// manifests/ate-install/atenet-router.yaml as the copy r. routerImage and
// envoyImage are the images of its two containers. allowedClientIDs are the
// SPIFFE IDs that may call the copy.
func renderIngressRouter(manifest []byte, r IngressRouter, routerImage, envoyImage string, allowedClientIDs ...string) (*ingressRouterObjects, error) {
	objects := &ingressRouterObjects{ServiceAccount: &corev1.ServiceAccount{}, EnvoyConfig: &corev1.ConfigMap{}, Deployment: &appsv1.Deployment{}, Service: &corev1.Service{}}
	counts := map[string]int{}
	for doc := range strings.SplitSeq(string(manifest), "\n---\n") {
		var meta struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			return nil, fmt.Errorf("while reading the kind of a document of the router manifest: %w", err)
		}
		var into any
		switch meta.Kind {
		case "ServiceAccount":
			into = objects.ServiceAccount
		case "ConfigMap":
			into = objects.EnvoyConfig
		case "Deployment":
			into = objects.Deployment
		case "Service":
			into = objects.Service
		default:
			// The copy uses no other object of the manifest.
			continue
		}
		counts[meta.Kind]++
		if err := yaml.UnmarshalStrict([]byte(doc), into); err != nil {
			return nil, fmt.Errorf("while decoding the %s of the router manifest: %w", meta.Kind, err)
		}
	}
	for _, kind := range []string{"ServiceAccount", "ConfigMap", "Deployment", "Service"} {
		if counts[kind] != 1 {
			return nil, fmt.Errorf("the router manifest holds %d objects of the kind %s, want 1", counts[kind], kind)
		}
	}

	account := objects.ServiceAccount
	account.Namespace, account.Name = r.Namespace, r.ServiceAccount
	if _, ok := account.Labels["app"]; !ok {
		return nil, errors.New("the router ServiceAccount has no label app")
	}
	account.Labels["app"] = r.Name

	objects.EnvoyConfig.Namespace = r.Namespace

	deployment := objects.Deployment
	deployment.Namespace, deployment.Name = r.Namespace, r.Name
	var matchLabels map[string]string
	if deployment.Spec.Selector != nil {
		matchLabels = deployment.Spec.Selector.MatchLabels
	}
	for _, place := range []struct {
		name   string
		labels map[string]string
	}{
		{"metadata.labels", deployment.Labels},
		{"spec.selector.matchLabels", matchLabels},
		{"spec.template.metadata.labels", deployment.Spec.Template.Labels},
	} {
		if _, ok := place.labels["app"]; !ok {
			return nil, fmt.Errorf("the router Deployment has no label app in %s", place.name)
		}
		place.labels["app"] = r.Name
	}
	deployment.Spec.Template.Spec.ServiceAccountName = r.ServiceAccount

	container := func(name string) (*corev1.Container, error) {
		containers := deployment.Spec.Template.Spec.Containers
		i := slices.IndexFunc(containers, func(c corev1.Container) bool { return c.Name == name })
		if i < 0 {
			return nil, fmt.Errorf("the router Deployment has no container %q", name)
		}
		return &containers[i], nil
	}
	router, err := container("atenet-router")
	if err != nil {
		return nil, err
	}
	argWithPrefix := func(prefix string) (*string, error) {
		i := slices.IndexFunc(router.Args, func(arg string) bool { return strings.HasPrefix(arg, prefix) })
		if i < 0 {
			return nil, fmt.Errorf("the container atenet-router has no argument with the prefix %q", prefix)
		}
		return &router.Args[i], nil
	}
	const namespaceArg, k8sAddress, dnsAddress = "--namespace=", "--ateapi-address=k8s:///", "--ateapi-address=dns:///"
	arg, err := argWithPrefix(namespaceArg)
	if err != nil {
		return nil, err
	}
	*arg = namespaceArg + r.Namespace
	// The k8s resolver needs a Role in the system namespace. DNS needs none.
	if arg, err = argWithPrefix(k8sAddress); err != nil {
		return nil, err
	}
	*arg = dnsAddress + strings.TrimPrefix(*arg, k8sAddress)

	envoy, err := container("envoy")
	if err != nil {
		return nil, err
	}
	router.Image, envoy.Image = routerImage, envoyImage
	router.Args = append(router.Args, "--ingress-allowed-spiffe-ids="+strings.Join(allowedClientIDs, ","))

	service := objects.Service
	service.Namespace, service.Name = r.Namespace, r.Name
	if _, ok := service.Spec.Selector["app"]; !ok {
		return nil, errors.New("the router Service has no selector app")
	}
	service.Spec.Selector["app"] = r.Name
	return objects, nil
}
