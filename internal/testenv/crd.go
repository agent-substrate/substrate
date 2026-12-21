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

package testenv

import (
	"context"
	"fmt"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	apiextensionsclientset "k8s.io/apiextensions-api/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/manifests/ate-install/generated"
)

const crdWaitTimeout = 15 * time.Second

func installCRDs(ctx context.Context, cfg *rest.Config) error {
	ctx, cancel := context.WithTimeout(ctx, crdWaitTimeout)
	defer cancel()

	rawCRDs, err := generated.CRDs()
	if err != nil {
		return fmt.Errorf("read embedded CRDs: %w", err)
	}
	cs, err := apiextensionsclientset.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("create apiextensions client: %w", err)
	}

	crds := make([]*apiextensionsv1.CustomResourceDefinition, 0, len(rawCRDs))
	waitingFor := map[schema.GroupVersion]sets.Set[string]{}
	for _, raw := range rawCRDs {
		var crd apiextensionsv1.CustomResourceDefinition
		if err := yaml.Unmarshal([]byte(raw), &crd); err != nil {
			return fmt.Errorf("unmarshal CRD: %w", err)
		}
		if _, err := cs.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &crd, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create CRD %q: %w", crd.Name, err)
		}
		crds = append(crds, &crd)
		for _, v := range crd.Spec.Versions {
			if !v.Served {
				continue
			}
			gv := schema.GroupVersion{Group: crd.Spec.Group, Version: v.Name}
			if waitingFor[gv] == nil {
				waitingFor[gv] = sets.New[string]()
			}
			waitingFor[gv].Insert(crd.Spec.Names.Plural)
		}
	}

	var lastReason string
	err = wait.PollUntilContextCancel(ctx, 100*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		for _, crd := range crds {
			got, err := cs.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crd.Name, metav1.GetOptions{})
			if err != nil {
				// keep the prior failure instead of overwriting it with context deadline exceeded
				if lastReason == "" || ctx.Err() == nil {
					lastReason = fmt.Sprintf("get CRD %q: %v", crd.Name, err)
				}
				return false, nil
			}
			if !crdEstablished(got) {
				lastReason = fmt.Sprintf("CRD %q not established", crd.Name)
				return false, nil
			}
		}
		// wait for discovery too; RESTMapper can lag behind Established
		for gv, want := range waitingFor {
			list, err := cs.Discovery().ServerResourcesForGroupVersionWithContext(ctx, gv.String())
			if err != nil {
				if lastReason == "" || ctx.Err() == nil {
					lastReason = fmt.Sprintf("discovery %s: %v", gv, err)
				}
				return false, nil
			}
			have := sets.New[string]()
			for _, r := range list.APIResources {
				have.Insert(r.Name)
			}
			if !have.IsSuperset(want) {
				missing := sets.List(want.Difference(have))
				lastReason = fmt.Sprintf("discovery %s missing %v", gv, missing)
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil && lastReason != "" {
		return fmt.Errorf("%w (%s)", err, lastReason)
	}
	return err
}

func crdEstablished(crd *apiextensionsv1.CustomResourceDefinition) bool {
	for _, c := range crd.Status.Conditions {
		if c.Type == apiextensionsv1.Established && c.Status == apiextensionsv1.ConditionTrue {
			return true
		}
	}
	return false
}
