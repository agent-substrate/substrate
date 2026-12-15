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
	"os"
	"path/filepath"
	"strings"
	"testing"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

func TestParseSandboxClasses(t *testing.T) {
	cases := []struct {
		raw         string
		wantGvisor  bool
		wantMicroVM bool
		wantErr     bool
	}{
		{raw: "", wantGvisor: true, wantMicroVM: true},
		{raw: "gvisor", wantGvisor: true},
		{raw: "microvm", wantMicroVM: true},
		{raw: "gvisor,microvm", wantGvisor: true, wantMicroVM: true},
		{raw: " microvm , gvisor ", wantGvisor: true, wantMicroVM: true},
		{raw: "gvisor,unknown", wantErr: true},
		{raw: "foo", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			gvisor, microvm, err := parseSandboxClasses(tc.raw)
			if (err != nil) != tc.wantErr {
				t.Fatalf("parseSandboxClasses(%q) err = %v, wantErr %v", tc.raw, err, tc.wantErr)
			}
			if gvisor != tc.wantGvisor || microvm != tc.wantMicroVM {
				t.Errorf("parseSandboxClasses(%q) = (%v, %v), want (%v, %v)", tc.raw, gvisor, microvm, tc.wantGvisor, tc.wantMicroVM)
			}
		})
	}
}

func TestMicroVMSandboxConfigManifest(t *testing.T) {
	path := filepath.Join(repoRoot(t), "manifests", "ate-install", "sandboxconfig-microvm.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	objs, err := kube.DecodeManifestBytes(raw)
	if err != nil {
		t.Fatalf("DecodeManifestBytes(%s): %v", path, err)
	}
	if len(objs) != 1 || objs[0].GetName() != microvmSandboxConfigName {
		t.Fatalf("decoded objects = %v, want single %s", objs, microvmSandboxConfigName)
	}
	var sc atev1.SandboxConfig
	if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(objs[0].Object, &sc); err != nil {
		t.Fatalf("decoding SandboxConfig: %v", err)
	}
	def, ok := sc.Spec.DefaultVersionConfig()
	if !ok {
		t.Fatalf("defaultVersion %q not found", sc.Spec.DefaultVersion)
	}
	for _, arch := range []string{"amd64", "arm64"} {
		assets := def.Assets[arch]
		for _, name := range []string{"cloud-hypervisor", "virtiofsd", "kata-kernel", "kata-image"} {
			af, ok := assets[name]
			if !ok {
				t.Fatalf("%s missing asset %q", arch, name)
			}
			if !strings.HasPrefix(af.URL, "https://") {
				t.Errorf("%s/%s url = %q, want https://", arch, name, af.URL)
			}
			if len(af.SHA256) != 64 {
				t.Errorf("%s/%s sha256 = %q, want 64 hex chars", arch, name, af.SHA256)
			}
		}
	}
}
