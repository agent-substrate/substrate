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

package server

import (
	"context"
	"testing"
	"time"

	"go.ate.dev/substrate/cmd/ateapi/internal/controlapi"
	"go.ate.dev/substrate/internal/cachesync"
	"k8s.io/client-go/informers"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestRequiredKubernetesCaches(t *testing.T) {
	kube := kubefake.NewClientset()
	ateletFactory, ateletPods := controlapi.AteletInformer(kube, "ate-system")
	scFactory := informers.NewSharedInformerFactory(kube, 0)
	scFactory.Storage().V1().StorageClasses().Lister()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(func() {
		cancel()
		ateletFactory.Shutdown()
		scFactory.Shutdown()
	})
	ateletFactory.Start(ctx.Done())
	scFactory.Start(ctx.Done())
	if err := cachesync.WaitForCacheSync(ctx, time.Second, requiredKubernetesCaches(ateletPods, scFactory)); err != nil {
		t.Fatalf("required caches should sync: %v", err)
	}
}
