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
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

// setupCSIWithoutACluster runs SetupCSI against an Env holding no cluster
// client, and reports the nil dereference that any step reaching for one would
// cause as a failure rather than a panicking test binary.
func setupCSIWithoutACluster(t *testing.T, e *Env, driver string) error {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("SetupCSI(%q) reached for the cluster: %v", driver, r)
		}
	}()
	return e.SetupCSI(context.Background(), driver)
}

// The prerequisites SetupCSI installs -- the CRDs, the ate-system namespace,
// the pod certificate CAs, a podcertificate controller rollout -- are
// prerequisites for a driver, and nothing else needs them. Running them for
// --setup-csi=none, which is what `deploy ate-system` passes by default,
// installs a controller nobody asked for; running them before the Kind check
// leaves that controller behind on the way to refusing a hostpath install on a
// cluster that was never going to support it; and running them before the value
// is understood at all does the same for a typo.
func TestSetupCSIDecidesBeforeTouchingTheCluster(t *testing.T) {
	for _, tc := range []struct {
		name   string
		driver string
		kind   bool
		error  string
	}{
		{name: "none", driver: "none"},
		{name: "hostpath off Kind", driver: "hostpath", error: "only supported for Kind"},
		{name: "both off Kind", driver: "both", error: "only supported for Kind"},
		{name: "unknown driver", driver: "nfsv4", error: `unknown CSI driver "nfsv4"`},
		{name: "the shell installer's true", driver: "true", error: `unknown CSI driver "true"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{Kind: tc.kind}}

			err := setupCSIWithoutACluster(t, e, tc.driver)
			if tc.error == "" {
				if err != nil {
					t.Fatalf("SetupCSI(%q) = %v, want nil", tc.driver, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("SetupCSI(%q) = nil, want an error containing %q", tc.driver, tc.error)
			}
			if !strings.Contains(err.Error(), tc.error) {
				t.Errorf("SetupCSI(%q) error = %v, want it to contain %q", tc.driver, err, tc.error)
			}
		})
	}
}

// functionBody returns the source of a top-level function in file, from its
// signature to the closing brace in the first column.
func functionBody(t *testing.T, file, signature string) string {
	t.Helper()
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("reading %s: %v", file, err)
	}
	start := strings.Index(string(src), signature)
	if start < 0 {
		t.Fatalf("%s does not contain %q; this test no longer checks anything", file, signature)
	}
	body := string(src)[start:]
	end := strings.Index(body, "\n}\n")
	if end < 0 {
		t.Fatalf("%s: no end found for %q", file, signature)
	}
	return body[:end]
}

// servicednssigner issues the Envoy sidecar's serving certificate from the
// csi-hostpath-controller Service, so a driver deployed before that Service
// exists has nothing to be issued against and never becomes ready. The shell
// installer created the Service first and said why.
//
// The step itself wants a Kind cluster and docker, so the ordering is pinned in
// the source rather than exercised.
func TestTheHostpathControllerServiceIsCreatedBeforeTheDriver(t *testing.T) {
	body := functionBody(t, "csi.go", "func (e *Env) setupCSIHostpath(")

	service := strings.Index(body, "csiHostpathControllerService")
	driver := strings.Index(body, "ApplyTolerant")
	switch {
	case service < 0:
		t.Fatal("setupCSIHostpath no longer applies csiHostpathControllerService")
	case driver < 0:
		t.Fatal("setupCSIHostpath no longer applies the driver bundle with ApplyTolerant")
	case service > driver:
		t.Error("setupCSIHostpath deploys the hostpath driver before creating the " +
			"csi-hostpath-controller Service; the Envoy sidecar cannot be issued a " +
			"certificate until the Service exists")
	}
}

// The e2e tests, the demos and the benchmarks all provision from csi-nfs, so
// both NFS setups register the one manifest that defines it rather than each
// carrying a copy that can drift.
func TestTheNFSSetupsRegisterTheSharedExternalVolumeClass(t *testing.T) {
	const manifest = "hack/csi/external-volume-class-nfs.yaml"
	root := repoRoot(t)

	raw, err := os.ReadFile(filepath.Join(root, manifest))
	if err != nil {
		t.Fatalf("reading %s: %v", manifest, err)
	}
	class, err := ExternalVolumeClassFromManifest(raw)
	if err != nil {
		t.Fatalf("parsing %s: %v", manifest, err)
	}
	if class.GetMetadata().GetName() != "csi-nfs" {
		t.Errorf("csi-nfs metadata.name = %q, want csi-nfs", class.GetMetadata().GetName())
	}
	if class.GetCsi().GetCsiDriver().GetName() != "csi-nfs" {
		t.Errorf("csi-nfs csi.csiDriver.name = %q, want csi-nfs", class.GetCsi().GetCsiDriver().GetName())
	}
	if !slices.Equal(class.GetCsi().GetMountOptions(), []string{"nfsvers=4.1"}) {
		t.Errorf("csi-nfs csi.mountOptions = %v, want [nfsvers=4.1]", class.GetCsi().GetMountOptions())
	}

	goRegister := functionBody(t, "substrate.go", "func externalVolumeClassesForDriver(")
	if !strings.Contains(goRegister, `"external-volume-class-nfs.yaml"`) {
		t.Errorf("externalVolumeClassesForDriver no longer loads %s", manifest)
	}
	nfsBody := functionBody(t, "csi.go", "func (e *Env) setupCSINFS(")
	if strings.Contains(nfsBody, "kind: StorageClass") {
		t.Error("setupCSINFS still creates a Kubernetes StorageClass")
	}
	if !strings.Contains(nfsBody, `deleteStorageClass(ctx, "csi-nfs-sc")`) {
		t.Error("setupCSINFS no longer cleans up legacy csi-nfs-sc StorageClass")
	}
	hpBody := functionBody(t, "csi.go", "func (e *Env) setupCSIHostpath(")
	if strings.Contains(hpBody, "kind: StorageClass") {
		t.Error("setupCSIHostpath still creates a Kubernetes StorageClass")
	}
	if !strings.Contains(hpBody, `deleteStorageClass(ctx, "csi-hostpath-sc")`) {
		t.Error("setupCSIHostpath no longer cleans up legacy csi-hostpath-sc StorageClass")
	}
	script, err := os.ReadFile(filepath.Join(root, "hack", "setup-csi-nfs-kind.sh"))
	if err != nil {
		t.Fatalf("reading the shell setup: %v", err)
	}
	if !strings.Contains(string(script), manifest) {
		t.Errorf("hack/setup-csi-nfs-kind.sh no longer registers %s", manifest)
	}
	if !strings.Contains(string(script), fmt.Sprintf(`.csi.csiDriver.name == %q`, class.GetCsi().GetCsiDriver().GetName())) {
		t.Errorf("hack/setup-csi-nfs-kind.sh csiDriver check does not match %s (%q)", manifest, class.GetCsi().GetCsiDriver().GetName())
	}
	for k, v := range class.GetCsi().GetParameters() {
		if !strings.Contains(string(script), fmt.Sprintf(`%q: %q`, k, v)) {
			t.Errorf("hack/setup-csi-nfs-kind.sh parameters check does not match %s (%q=%q)", manifest, k, v)
		}
	}
	for _, opt := range class.GetCsi().GetMountOptions() {
		if !strings.Contains(string(script), fmt.Sprintf(`%q`, opt)) {
			t.Errorf("hack/setup-csi-nfs-kind.sh mountOptions check does not match %s (%q)", manifest, opt)
		}
	}
	for name, src := range map[string]string{
		"externalVolumeClassesForDriver": goRegister,
		"hack/setup-csi-nfs-kind.sh":     string(script),
	} {
		if strings.Contains(src, "\ncsi:") {
			t.Errorf("%s defines an ExternalVolumeClass inline; register %s instead", name, manifest)
		}
	}
}

// Each --setup-csi value selects the drivers its name says.
func TestCSIDriverSpellings(t *testing.T) {
	for _, tc := range []struct {
		driver string
		want   csiDriverSpec
	}{
		{"nfs", csiDriverSpec{nfs: true}},
		{"hostpath", csiDriverSpec{hostpath: true}},
		{"both", csiDriverSpec{hostpath: true, nfs: true}},
		{"none", csiDriverSpec{}},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			got, ok := csiDrivers[tc.driver]
			if !ok {
				t.Fatalf("csiDrivers has no entry for %q", tc.driver)
			}
			if got != tc.want {
				t.Errorf("csiDrivers[%q] = %+v, want %+v", tc.driver, got, tc.want)
			}
			if got.installsNothing() != (got == csiDriverSpec{}) {
				t.Errorf("csiDrivers[%q].installsNothing() = %v for %+v", tc.driver, got.installsNothing(), got)
			}
		})
	}
}

// decodeYAML unmarshals a manifest defined in csi.go.
func decodeYAML(t *testing.T, name, src string, into any) {
	t.Helper()
	if err := yaml.Unmarshal([]byte(src), into); err != nil {
		t.Fatalf("%s does not parse: %v", name, err)
	}
}

// ateapi verifies tls.serverName, which must be the <service>.<namespace>.svc name servicednssigner issues.
func TestTheNFSDriverConfigEnablesTLSAgainstTheControllerService(t *testing.T) {
	var svc corev1.Service
	decodeYAML(t, "csiNFSControllerService", csiNFSControllerService, &svc)
	var cfg struct {
		Spec struct {
			ControllerEndpoint string `json:"controllerEndpoint"`
			TLS                *struct {
				Enabled        bool   `json:"enabled"`
				UsePodIdentity bool   `json:"usePodIdentity"`
				ServerName     string `json:"serverName"`
			} `json:"tls"`
		} `json:"spec"`
	}
	decodeYAML(t, "csiNFSDriverConfig", csiNFSDriverConfig, &cfg)

	if cfg.Spec.TLS == nil || !cfg.Spec.TLS.Enabled || !cfg.Spec.TLS.UsePodIdentity {
		t.Fatalf("csiNFSDriverConfig tls = %+v, want enabled with pod identity", cfg.Spec.TLS)
	}
	if want := svc.Name + "." + svc.Namespace + ".svc"; cfg.Spec.TLS.ServerName != want {
		t.Errorf("tls.serverName = %q, want %q, the name servicednssigner issues", cfg.Spec.TLS.ServerName, want)
	}
	if want := "tcp://" + svc.Name + "." + svc.Namespace + ".svc.cluster.local:" + strconv.Itoa(int(svc.Spec.Ports[0].Port)); cfg.Spec.ControllerEndpoint != want {
		t.Errorf("controllerEndpoint = %q, want %q", cfg.Spec.ControllerEndpoint, want)
	}
}

func TestTheNFSControllerListensOnIPv4AndIPv6(t *testing.T) {
	var configMap corev1.ConfigMap
	decodeYAML(t, "csiNFSEnvoyConfigMap", csiNFSEnvoyConfigMap("spiffe://test"), &configMap)
	want := `socket_address: { address: "::", ipv4_compat: true, port_value: 10000 }`
	if !strings.Contains(configMap.Data["envoy.yaml"], want) {
		t.Errorf("Envoy listener does not contain %q", want)
	}
}

// hack/setup-csi-nfs-kind.sh is the same install by hand and must keep the same security decisions.
func TestTheNFSShellSetupMatchesTheGoSetup(t *testing.T) {
	script, err := os.ReadFile(filepath.Join(repoRoot(t), "hack", "setup-csi-nfs-kind.sh"))
	if err != nil {
		t.Fatalf("reading the shell setup: %v", err)
	}
	src := string(script)

	for _, forbidden := range []string{"socat:", "privileged: true", "StorageClass"} {
		if strings.Contains(src, forbidden) {
			t.Errorf("hack/setup-csi-nfs-kind.sh still contains %q", forbidden)
		}
	}
	for _, required := range []string{
		`socket_address: { address: "::", ipv4_compat: true, port_value: 10000 }`,
		"require_client_certificate: true",
		"serverName: csi-nfs-controller.kube-system.svc\n",
		"usePodIdentity: true",
		"/sa/ate-api-server",
		"ExternalVolumes",
		"--preview create external-volume-class -f",
	} {
		if !strings.Contains(src, required) {
			t.Errorf("hack/setup-csi-nfs-kind.sh no longer contains %q", required)
		}
	}
	if service, driver := strings.Index(src, "name: csi-nfs-controller\n  namespace: kube-system"), strings.Index(src, "csi-nfs-controller.yaml"); service < 0 || driver < 0 || service > driver {
		t.Error("hack/setup-csi-nfs-kind.sh deploys the NFS driver before creating the csi-nfs-controller Service")
	}
	if cdc, evc := strings.Index(src, "kind: CSIDriverConfig"), strings.Index(src, "external-volume-class-nfs.yaml"); cdc < 0 || evc < 0 || cdc > evc {
		t.Error("hack/setup-csi-nfs-kind.sh registers the csi-nfs ExternalVolumeClass before creating the CSIDriverConfig")
	}
}

// The hostpath proxy needs no more than root to reach the driver's socket.
func TestTheHostpathProxyIsNotPrivileged(t *testing.T) {
	objs, err := kube.LoadPath(filepath.Join(repoRoot(t), "hack", "third_party", "csi-driver-host-path", "deploy", "csi-hostpath-testing.yaml"))
	if err != nil {
		t.Fatalf("loading the hostpath proxy manifest: %v", err)
	}
	var found bool
	for _, obj := range objs {
		if obj.GetKind() != "StatefulSet" {
			continue
		}
		containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		for _, c := range containers {
			c := c.(map[string]any)
			found = true
			if privileged, _, _ := unstructured.NestedBool(c, "securityContext", "privileged"); privileged {
				t.Errorf("%s container %q is privileged", kube.Describe(obj), c["name"])
			}
		}
	}
	if !found {
		t.Fatal("csi-hostpath-testing.yaml no longer holds a proxy StatefulSet")
	}
}
