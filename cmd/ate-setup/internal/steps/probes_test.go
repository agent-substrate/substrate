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

package steps

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

// Verify the postgres StatefulSet carries a TCP startupProbe ahead of
// livenessProbe so initdb is not killed on slow runners, and that postgres,
// API, and IDP liveness probes set timeoutSeconds to at least 5s.
func TestControlPlaneProbes(t *testing.T) {
	for _, kind := range []bool{false, true} {
		objs := postgresObjects(t, kind)
		pgObj := findObject(objs, "StatefulSet", "postgres")
		if pgObj == nil {
			t.Fatalf("postgres manifest (kind=%v) has no StatefulSet postgres", kind)
		}
		var postgres appsv1.StatefulSet
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(pgObj.Object, &postgres); err != nil {
			t.Fatal(err)
		}
		if len(postgres.Spec.Template.Spec.Containers) == 0 {
			t.Fatalf("postgres StatefulSet (kind=%v) has no containers", kind)
		}
		pgContainer := postgres.Spec.Template.Spec.Containers[0]
		if pgContainer.StartupProbe == nil {
			t.Fatalf("postgres container (kind=%v) lacks a startupProbe", kind)
		}
		if pgContainer.StartupProbe.FailureThreshold*pgContainer.StartupProbe.PeriodSeconds < 60 {
			t.Errorf("postgres startupProbe (kind=%v) budget = %ds, want at least 60s",
				kind, pgContainer.StartupProbe.FailureThreshold*pgContainer.StartupProbe.PeriodSeconds)
		}
		if pgContainer.StartupProbe.TCPSocket == nil || pgContainer.StartupProbe.TCPSocket.Port != intstr.FromString("postgres") {
			t.Errorf("postgres startupProbe (kind=%v) tcpSocket = %v, want port postgres", kind, pgContainer.StartupProbe.TCPSocket)
		}
		if pgContainer.StartupProbe.TimeoutSeconds < 5 {
			t.Errorf("postgres startupProbe (kind=%v) timeoutSeconds = %d, want >= 5", kind, pgContainer.StartupProbe.TimeoutSeconds)
		}
		if pgContainer.LivenessProbe == nil || pgContainer.LivenessProbe.TimeoutSeconds < 5 {
			t.Errorf("postgres livenessProbe (kind=%v) = %v, want timeoutSeconds >= 5", kind, pgContainer.LivenessProbe)
		}
	}

	e := &Env{Cfg: &config.Config{Root: repoRoot(t)}}
	for _, tc := range []struct {
		manifest string
		deploy   string
	}{
		{"ate-api-server.yaml", "ate-api-server"},
		{"ate-idp-server.yaml", "ate-idp-server"},
	} {
		t.Run(tc.deploy, func(t *testing.T) {
			raw, err := e.render(e.Cfg.Manifest(tc.manifest))
			if err != nil {
				t.Fatal(err)
			}
			objs, err := kube.DecodeManifestBytes(raw)
			if err != nil {
				t.Fatal(err)
			}
			obj := findObject(objs, "Deployment", tc.deploy)
			if obj == nil {
				t.Fatalf("manifest %s has no Deployment %s", tc.manifest, tc.deploy)
			}
			var dep appsv1.Deployment
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &dep); err != nil {
				t.Fatal(err)
			}
			if len(dep.Spec.Template.Spec.Containers) == 0 {
				t.Fatalf("Deployment %s has no containers", tc.deploy)
			}
			probe := dep.Spec.Template.Spec.Containers[0].LivenessProbe
			if probe == nil {
				t.Fatalf("Deployment %s lacks a livenessProbe", tc.deploy)
			}
			if probe.TimeoutSeconds < 5 {
				t.Errorf("%s livenessProbe.timeoutSeconds = %d, want >= 5", tc.deploy, probe.TimeoutSeconds)
			}
		})
	}
}
