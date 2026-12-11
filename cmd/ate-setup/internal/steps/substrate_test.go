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
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

// TestActorTemplateFromManifestDemos parses the protojson ActorTemplate
// manifests that only the shell installers deploy; the manifests of demos
// registered with ate-setup are covered by the demos package's render test.
// Substitutions mirror what the deploying script performs.
func TestActorTemplateFromManifestDemos(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot: %v", err)
	}

	// The values benchmarking/automation/workloads/ substitutes.
	benchmarkValues := map[string]string{
		"${ACTOR_CPU_MILLICORES}": "1000",
		"${ACTOR_MEMORY_BYTES}":   "268435456",
		"${ACTOR_MEMORY}":         "256Mi",
		"${ATE_ENV_IMAGE}":        "gcr.io/example/ate-env-guest@sha256:1d38934ef1dac71fcb1f1286de734e06ab2e19747279bccbd37bfe69e0d5bc72",
		"${OTLP_ENDPOINT}":        "http://otel-collector.otel-system:4317",
	}

	tests := []struct {
		relPath string
		values  map[string]string
		want    resources.ActorTemplateRef
	}{
		{
			relPath: "demos/counter/counter-microvm-csi-test-template.yaml",
			want:    resources.ActorTemplateRef{Atespace: "ate-demo-counter-microvm-csi", Name: "counter-microvm-csi"},
		},
		{
			relPath: "demos/jupyter/jupyter-template.yaml.tmpl",
			want:    resources.ActorTemplateRef{Atespace: "ate-demo-jupyter", Name: "jupyter"},
		},
		{
			relPath: "demos/sandbox/manual-test-multi-template.yaml",
			want:    resources.ActorTemplateRef{Atespace: "ate-manual-test-multi", Name: "sandbox-template"},
		},
		{
			relPath: "benchmarking/workloads/manifests/ate-env-template.yaml.tmpl",
			values:  benchmarkValues,
			want:    resources.ActorTemplateRef{Atespace: "benchmark-workloads", Name: "ate-env"},
		},
		{
			relPath: "benchmarking/workloads/manifests/sleep-template.yaml.tmpl",
			values:  benchmarkValues,
			want:    resources.ActorTemplateRef{Atespace: "benchmark-workloads", Name: "sleep"},
		},
		{
			relPath: "benchmarking/workloads/manifests/glutton-template.yaml.tmpl",
			values:  benchmarkValues,
			want:    resources.ActorTemplateRef{Atespace: "benchmark-workloads", Name: "glutton"},
		},
		{
			relPath: "benchmarking/workloads/manifests/glutton-durdir-data-template.yaml.tmpl",
			values:  benchmarkValues,
			want:    resources.ActorTemplateRef{Atespace: "benchmark-workloads", Name: "glutton-durdir-data"},
		},
		{
			relPath: "benchmarking/workloads/manifests/glutton-durdir-full-template.yaml.tmpl",
			values:  benchmarkValues,
			want:    resources.ActorTemplateRef{Atespace: "benchmark-workloads", Name: "glutton-durdir-full"},
		},
		{
			relPath: "benchmarking/nighthawk-egress/traffic-driver-template.yaml.tmpl",
			want:    resources.ActorTemplateRef{Atespace: "nighthawk", Name: "traffic-driver"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.relPath, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(root, tc.relPath))
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			manifest := string(data)
			for placeholder, value := range tc.values {
				manifest = strings.ReplaceAll(manifest, placeholder, value)
			}
			if i := strings.Index(manifest, "${"); i >= 0 {
				t.Fatalf("unsubstituted placeholder remains: %s", manifest[i:min(i+40, len(manifest))])
			}
			template, err := ActorTemplateFromManifest([]byte(manifest))
			if err != nil {
				t.Fatalf("ActorTemplateFromManifest: %v", err)
			}
			if got := resources.ActorTemplateRefFromActorTemplate(template); got != tc.want {
				t.Errorf("manifest names template %s, want %s", got, tc.want)
			}
			// The API rejects storageLocation without its preview gate.
			if got := template.GetSnapshotConfig().GetStorageLocation(); got != "" {
				t.Errorf("manifest sets storageLocation %q, want none", got)
			}
		})
	}
}

func TestActorTemplateFromManifestErrors(t *testing.T) {
	tests := []struct {
		name     string
		manifest string
	}{
		{name: "empty", manifest: ""},
		{name: "not yaml", manifest: ":\t:"},
		// Strict parsing: a typo must fail rather than silently drop the field.
		{name: "unknown field", manifest: "metadata:\n  atespace: a\n  name: t\nsnapshotsConfig: {}\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ActorTemplateFromManifest([]byte(tc.manifest)); err == nil {
				t.Error("ActorTemplateFromManifest succeeded, want error")
			}
		})
	}
}

// failingControlClient fails every GetActorTemplate with a fixed error.
type failingControlClient struct {
	ateapi.ControlClient
	err error
}

func (f failingControlClient) GetActorTemplate(ctx context.Context, in *ateapi.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapi.ActorTemplate, error) {
	return nil, f.err
}

// TestWaitActorTemplateGoldenTimeoutIncludesLastError: a wait that spent its
// budget on failing Gets must surface the RPC error, not just "timed out".
func TestWaitActorTemplateGoldenTimeoutIncludesLastError(t *testing.T) {
	getErr := errors.New("connection refused")
	client := &ateclient.Client{ControlClient: failingControlClient{err: getErr}}
	ref := resources.ActorTemplateRef{Atespace: "ate-demo", Name: "counter"}

	err := WaitActorTemplateGolden(context.Background(), client, ref, 0)
	if err == nil {
		t.Fatal("WaitActorTemplateGolden succeeded, want timeout error")
	}
	if !errors.Is(err, getErr) {
		t.Errorf("WaitActorTemplateGolden error = %v, want it to wrap %v", err, getErr)
	}
}

// disabledTemplateClient serves one ActorTemplate that opted out of the
// golden snapshot and has no golden status.
type disabledTemplateClient struct {
	ateapi.ControlClient
}

func (disabledTemplateClient) GetActorTemplate(_ context.Context, in *ateapi.GetActorTemplateRequest, _ ...grpc.CallOption) (*ateapi.ActorTemplate, error) {
	return &ateapi.ActorTemplate{
		Metadata:       &ateapi.ResourceMetadata{Atespace: in.GetActorTemplate().GetAtespace(), Name: in.GetActorTemplate().GetName()},
		SnapshotConfig: &ateapi.SnapshotConfig{GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED}},
	}, nil
}

// TestWaitActorTemplateGoldenDisabledTemplateReady: a template that opted out
// never gets a golden tag or an error, so the wait must treat it as ready
// instead of timing out.
func TestWaitActorTemplateGoldenDisabledTemplateReady(t *testing.T) {
	client := &ateclient.Client{ControlClient: disabledTemplateClient{}}
	ref := resources.ActorTemplateRef{Atespace: "ate-demo", Name: "counter"}

	if err := WaitActorTemplateGolden(context.Background(), client, ref, 0); err != nil {
		t.Fatalf("WaitActorTemplateGolden on a disabled template = %v, want nil", err)
	}
}

type recordingCreateActorClient struct {
	ateapi.ControlClient
	got *ateapi.CreateActorRequest
	err error
}

func (r *recordingCreateActorClient) CreateActor(_ context.Context, in *ateapi.CreateActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	r.got = in
	if r.err != nil {
		return nil, r.err
	}
	return in.GetActor(), nil
}

func TestCreateActor(t *testing.T) {
	actorRef := resources.ActorRef{Atespace: "claude-multiplex-demo", Name: "luna"}
	tmplRef := resources.ActorTemplateRef{Atespace: "claude-multiplex-demo", Name: "agent-luna"}

	t.Run("creates actor with template ref", func(t *testing.T) {
		rec := &recordingCreateActorClient{}
		client := &ateclient.Client{ControlClient: rec}
		if err := CreateActor(context.Background(), client, actorRef, tmplRef); err != nil {
			t.Fatalf("CreateActor = %v, want nil", err)
		}
		if got := resources.ActorRefFromActor(rec.got.GetActor()); got != actorRef {
			t.Errorf("created actor ref = %s, want %s", got, actorRef)
		}
		if got := resources.ActorTemplateRefFromObjectRef(rec.got.GetActor().GetActorTemplate()); got != tmplRef {
			t.Errorf("created actor template ref = %s, want %s", got, tmplRef)
		}
	})

	t.Run("idempotent on AlreadyExists", func(t *testing.T) {
		rec := &recordingCreateActorClient{err: status.Error(codes.AlreadyExists, "exists")}
		client := &ateclient.Client{ControlClient: rec}
		if err := CreateActor(context.Background(), client, actorRef, tmplRef); err != nil {
			t.Fatalf("CreateActor on AlreadyExists = %v, want nil", err)
		}
	})
}

type recordingCreateEgressPolicyClient struct {
	ateapi.ControlClient
	got *ateapi.CreateActorEgressPolicyRequest
	err error
}

func (r *recordingCreateEgressPolicyClient) CreateActorEgressPolicy(_ context.Context, in *ateapi.CreateActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	r.got = in
	if r.err != nil {
		return nil, r.err
	}
	return in.GetEgressPolicy(), nil
}

func TestCreateActorEgressPolicy(t *testing.T) {
	actorRef := resources.ActorRef{Atespace: "claude-multiplex-demo", Name: "luna"}
	rules := []*ateapi.EgressRule{{TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: []string{"api.anthropic.com"}}}}

	t.Run("creates the actor's singleton policy", func(t *testing.T) {
		rec := &recordingCreateEgressPolicyClient{}
		client := &ateclient.Client{ControlClient: rec}
		if err := CreateActorEgressPolicy(context.Background(), client, actorRef, rules); err != nil {
			t.Fatalf("CreateActorEgressPolicy = %v, want nil", err)
		}
		if got := resources.ActorRefFromObjectRef(rec.got.GetActor()); got != actorRef {
			t.Errorf("policy parent = %s, want %s", got, actorRef)
		}
		meta := rec.got.GetEgressPolicy().GetMetadata()
		if meta.GetAtespace() != actorRef.Atespace || meta.GetName() != resources.SingletonName {
			t.Errorf("policy metadata = %s/%s, want %s/%s", meta.GetAtespace(), meta.GetName(), actorRef.Atespace, resources.SingletonName)
		}
		if got := rec.got.GetEgressPolicy().GetRules(); len(got) != 1 || got[0] != rules[0] {
			t.Errorf("policy rules = %v, want %v", got, rules)
		}
	})

	t.Run("idempotent on AlreadyExists", func(t *testing.T) {
		rec := &recordingCreateEgressPolicyClient{err: status.Error(codes.AlreadyExists, "exists")}
		client := &ateclient.Client{ControlClient: rec}
		if err := CreateActorEgressPolicy(context.Background(), client, actorRef, rules); err != nil {
			t.Fatalf("CreateActorEgressPolicy on AlreadyExists = %v, want nil", err)
		}
	})
}

func TestCSIDriverFromManifest(t *testing.T) {
	root := repoRoot(t)

	var nfsSvc, hpSvc corev1.Service
	decodeYAML(t, "csiNFSControllerService", csiNFSControllerService, &nfsSvc)
	decodeYAML(t, "csiHostpathControllerService", csiHostpathControllerService, &hpSvc)

	for _, tc := range []struct {
		relPath string
		name    string
		driver  string
		svc     corev1.Service
	}{
		{
			relPath: "hack/csi/csi-driver-nfs.yaml",
			name:    "csi-nfs",
			driver:  "nfs.csi.k8s.io",
			svc:     nfsSvc,
		},
		{
			relPath: "hack/csi/csi-driver-hostpath.yaml",
			name:    "csi-hostpath",
			driver:  "hostpath.csi.k8s.io",
			svc:     hpSvc,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(root, tc.relPath))
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", tc.relPath, err)
			}
			driver, err := CSIDriverFromManifest(raw)
			if err != nil {
				t.Fatalf("CSIDriverFromManifest(%s): %v", tc.relPath, err)
			}
			if driver.GetMetadata().GetName() != tc.name {
				t.Errorf("metadata.name = %q, want %q", driver.GetMetadata().GetName(), tc.name)
			}
			if driver.GetDriverName() != tc.driver {
				t.Errorf("driverName = %q, want %q", driver.GetDriverName(), tc.driver)
			}
			wantHost := tc.svc.Name + "." + tc.svc.Namespace + ".svc.cluster.local"
			wantPort := tc.svc.Spec.Ports[0].Port
			if driver.GetControllerEndpoint().GetHost() != wantHost || driver.GetControllerEndpoint().GetPort() != wantPort {
				t.Errorf("controllerEndpoint = %v, want %s:%d", driver.GetControllerEndpoint(), wantHost, wantPort)
			}
			wantServer := tc.svc.Name + "." + tc.svc.Namespace + ".svc"
			if driver.GetTls() == nil || driver.GetTls().GetServerName() != wantServer {
				t.Errorf("tls = %+v, want serverName %q", driver.GetTls(), wantServer)
			}
		})
	}

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: ""},
		{name: "invalid yaml", raw: ":\n  - [unclosed"},
		{name: "unknown field", raw: "metadata:\n  name: csi-nfs\nunknownField: value\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := CSIDriverFromManifest([]byte(tc.raw)); err == nil {
				t.Fatalf("CSIDriverFromManifest(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestCSIDriversForDriver(t *testing.T) {
	cfg := &config.Config{Root: repoRoot(t)}
	for _, tc := range []struct {
		driver string
		want   []string
	}{
		{driver: "none", want: nil},
		{driver: "nfs", want: []string{"csi-nfs"}},
		{driver: "hostpath", want: []string{"csi-hostpath"}},
		{driver: "both", want: []string{"csi-hostpath", "csi-nfs"}},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			drivers, err := csiDriversForDriver(cfg, csiDrivers[tc.driver])
			if err != nil {
				t.Fatalf("csiDriversForDriver(%q) = %v", tc.driver, err)
			}
			if len(drivers) != len(tc.want) {
				t.Fatalf("len(drivers) = %d, want %d", len(drivers), len(tc.want))
			}
			for i, name := range tc.want {
				if drivers[i].GetMetadata().GetName() != name {
					t.Errorf("drivers[%d].name = %q, want %q", i, drivers[i].GetMetadata().GetName(), name)
				}
			}
		})
	}

	t.Run("missing manifest returns error", func(t *testing.T) {
		if _, err := csiDriversForDriver(&config.Config{Root: t.TempDir()}, csiDrivers["nfs"]); err == nil {
			t.Fatal("csiDriversForDriver with empty root = nil, want error")
		}
	})
}

func TestRegisterCSIDriversEarlySkipsAndErrors(t *testing.T) {
	root := repoRoot(t)

	t.Run("unknown driver returns error", func(t *testing.T) {
		env := &Env{Cfg: &config.Config{Root: root}}
		if err := env.RegisterCSIDrivers(context.Background(), "bogus"); err == nil {
			t.Fatal("RegisterCSIDrivers(bogus) = nil, want error")
		}
	})

	t.Run("driver none skips", func(t *testing.T) {
		env := &Env{Cfg: &config.Config{Root: root}}
		if err := env.RegisterCSIDrivers(context.Background(), "none"); err != nil {
			t.Fatalf("RegisterCSIDrivers(none) = %v, want nil", err)
		}
	})

	for _, tc := range []struct {
		name  string
		gates []string
	}{
		{name: "empty gates"},
		{name: "unrelated gate", gates: []string{"OtherGate"}},
		{name: "ExternalVolumes", gates: []string{"ExternalVolumes"}},
		{name: "ALL", gates: []string{"ALL"}},
	} {
		t.Run("skips without ate-api-server "+tc.name, func(t *testing.T) {
			env := &Env{
				Cfg:  &config.Config{Root: root, PreviewGates: tc.gates},
				Kube: fakeKube(t),
			}
			if err := env.RegisterCSIDrivers(context.Background(), "both"); err != nil {
				t.Fatalf("RegisterCSIDrivers(both) = %v, want nil", err)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		gates []string
	}{
		{name: "empty gates"},
		{name: "unrelated gate", gates: []string{"OtherGate"}},
	} {
		t.Run("attempts registration when ate-api-server is deployed with "+tc.name, func(t *testing.T) {
			badKubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
			if err := os.WriteFile(badKubeconfig, []byte("invalid: ["), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			apiDeployment := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: NamespaceAteSystem,
					Name:      "ate-api-server",
				},
			}
			env := &Env{
				Cfg: &config.Config{
					Root:         root,
					PreviewGates: tc.gates,
					Kubeconfig:   badKubeconfig,
				},
				Kube: fakeKube(t, apiDeployment),
			}
			if err := env.RegisterCSIDrivers(context.Background(), "nfs"); err == nil {
				t.Fatal("RegisterCSIDrivers(nfs) = nil, want kubeconfig parse error proving client PreviewGates did not skip registration")
			}
		})
	}
}

type fakeCSIDriverClient struct {
	stored    map[string]*ateapi.CsiDriver
	createErr error
	getErr    error
	updateErr error
	creates   int
	gets      int
	updates   int
	lastUpd   *ateapi.CsiDriver
}

func (f *fakeCSIDriverClient) CreateCsiDriver(_ context.Context, in *ateapi.CreateCsiDriverRequest, _ ...grpc.CallOption) (*ateapi.CsiDriver, error) {
	f.creates++
	if f.createErr != nil {
		return nil, f.createErr
	}
	driver := in.GetCsiDriver()
	name := driver.GetMetadata().GetName()
	for existingName, existing := range f.stored {
		if existingName == name {
			return nil, status.Errorf(codes.AlreadyExists, "CsiDriver %q already exists", name)
		}
		if existing.GetDriverName() == driver.GetDriverName() {
			return nil, status.Errorf(codes.FailedPrecondition, "CsiDriver for driver_name %q already exists", driver.GetDriverName())
		}
	}
	f.stored[name] = proto.CloneOf(driver)
	return driver, nil
}

func (f *fakeCSIDriverClient) GetCsiDriver(_ context.Context, in *ateapi.GetCsiDriverRequest, _ ...grpc.CallOption) (*ateapi.CsiDriver, error) {
	f.gets++
	if f.getErr != nil {
		return nil, f.getErr
	}
	name := in.GetCsiDriver().GetName()
	driver, ok := f.stored[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "csi driver %q not found", name)
	}
	return proto.CloneOf(driver), nil
}

func (f *fakeCSIDriverClient) UpdateCsiDriver(_ context.Context, in *ateapi.UpdateCsiDriverRequest, _ ...grpc.CallOption) (*ateapi.CsiDriver, error) {
	f.updates++
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	driver := proto.CloneOf(in.GetCsiDriver())
	f.lastUpd = driver
	f.stored[driver.GetMetadata().GetName()] = driver
	return driver, nil
}

// fakeCSIDriverServer wraps fakeCSIDriverClient behind a real gRPC
// ControlServer with preview.UnaryServerInterceptor, matching ate-api-server's
// preview header opt-in and ExternalVolumes gate rejection.
type fakeCSIDriverServer struct {
	ateapi.UnimplementedControlServer
	gateEnabled bool
	backend     *fakeCSIDriverClient
}

func (s *fakeCSIDriverServer) checkGate(ctx context.Context) error {
	if !s.gateEnabled || preview.IsOptedOut(ctx) {
		return status.Error(codes.FailedPrecondition, "/ateapi.v1.Control/CreateCsiDriver requires the ExternalVolumes preview gate and the Ate-Preview-Allowed header")
	}
	return nil
}

func (s *fakeCSIDriverServer) CreateCsiDriver(ctx context.Context, req *ateapi.CreateCsiDriverRequest) (*ateapi.CsiDriver, error) {
	if err := s.checkGate(ctx); err != nil {
		s.backend.creates++
		return nil, err
	}
	return s.backend.CreateCsiDriver(ctx, req)
}

func (s *fakeCSIDriverServer) GetCsiDriver(ctx context.Context, req *ateapi.GetCsiDriverRequest) (*ateapi.CsiDriver, error) {
	return s.backend.GetCsiDriver(ctx, req)
}

func (s *fakeCSIDriverServer) UpdateCsiDriver(ctx context.Context, req *ateapi.UpdateCsiDriverRequest) (*ateapi.CsiDriver, error) {
	if err := s.checkGate(ctx); err != nil {
		s.backend.updates++
		return nil, err
	}
	return s.backend.UpdateCsiDriver(ctx, req)
}

func dialFakeCSIDriverServer(t *testing.T, gateEnabled bool, backend *fakeCSIDriverClient) ateapi.ControlClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.UnaryInterceptor(preview.NewForTest(t).UnaryServerInterceptor(nil)))
	ateapi.RegisterControlServer(srv, &fakeCSIDriverServer{
		gateEnabled: gateEnabled,
		backend:     backend,
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	// Dial without preview.DialOptionsWithOptIn to match RegisterCSIDrivers
	// when the client did not pass --preview=ExternalVolumes.
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return ateapi.NewControlClient(conn)
}

func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	orig := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = orig }()

	done := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(r)
		done <- string(data)
	}()

	fn()
	_ = w.Close()
	out := <-done
	_ = r.Close()
	return out
}

func TestRegisterCSIDriversClient(t *testing.T) {
	const storedUID = "11111111-2222-3333-4444-555555555555"
	nfs := &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-nfs"},
		DriverName:         "nfs.csi.k8s.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs-controller.kube-system.svc.cluster.local", Port: 50052},
		Tls: &ateapi.CsiDriverTlsConfig{
			ServerName: "csi-nfs-controller.kube-system.svc",
		},
	}
	plain := &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-plain"},
		DriverName:         "plain.csi.k8s.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 9000},
	}

	t.Run("succeeds without client preview gate when server accepts", func(t *testing.T) {
		env := &Env{Cfg: &config.Config{Root: repoRoot(t)}} // PreviewGates is empty
		drivers, err := csiDriversForDriver(env.Cfg, csiDrivers["both"])
		if err != nil {
			t.Fatalf("csiDriversForDriver(both) = %v", err)
		}
		backend := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{}}
		grpcClient := dialFakeCSIDriverServer(t, true, backend)
		if err := registerCSIDrivers(context.Background(), grpcClient, drivers); err != nil {
			t.Fatalf("registerCSIDrivers = %v, want nil", err)
		}
		if backend.creates != 2 || len(backend.stored) != 2 {
			t.Errorf("creates=%d stored=%d, want 2/2", backend.creates, len(backend.stored))
		}
	})

	t.Run("skips with warning when server rejects disabled ExternalVolumes gate", func(t *testing.T) {
		t.Run("on create", func(t *testing.T) {
			backend := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{}}
			grpcClient := dialFakeCSIDriverServer(t, false, backend)
			var err error
			stderr := captureStderr(t, func() {
				err = registerCSIDrivers(context.Background(), grpcClient, []*ateapi.CsiDriver{nfs, plain})
			})
			if err != nil {
				t.Fatalf("registerCSIDrivers = %v, want nil", err)
			}
			if backend.creates != 1 {
				t.Errorf("creates = %d, want 1 (stop after first gate rejection)", backend.creates)
			}
			if !strings.Contains(stderr, "Warning:") || !strings.Contains(stderr, string(preview.GateExternalVolumes)) {
				t.Errorf("stderr = %q, want warning naming %s", stderr, preview.GateExternalVolumes)
			}
		})

		t.Run("on update", func(t *testing.T) {
			drifted := proto.CloneOf(nfs)
			drifted.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.9", Port: 50052}
			client := &fakeCSIDriverClient{
				stored:    map[string]*ateapi.CsiDriver{"csi-nfs": drifted},
				updateErr: status.Error(codes.FailedPrecondition, "/ateapi.v1.Control/UpdateCsiDriver requires the ExternalVolumes preview gate and the Ate-Preview-Allowed header"),
			}
			var err error
			stderr := captureStderr(t, func() {
				err = registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs})
			})
			if err != nil {
				t.Fatalf("registerCSIDrivers = %v, want nil", err)
			}
			if !strings.Contains(stderr, "Warning:") || !strings.Contains(stderr, string(preview.GateExternalVolumes)) {
				t.Errorf("stderr = %q, want warning naming %s", stderr, preview.GateExternalVolumes)
			}
		})
	})

	t.Run("creates missing drivers", func(t *testing.T) {
		client := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{}}
		if err := registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs, plain}); err != nil {
			t.Fatalf("registerCSIDrivers = %v, want nil", err)
		}
		if client.creates != 2 || client.gets != 0 || client.updates != 0 {
			t.Errorf("creates=%d gets=%d updates=%d, want 2/0/0", client.creates, client.gets, client.updates)
		}
	})

	t.Run("AlreadyExists matching spec keeps existing without update", func(t *testing.T) {
		existingNFS := proto.CloneOf(nfs)
		existingNFS.Metadata = &ateapi.ResourceMetadata{Name: "csi-nfs", Uid: storedUID, Version: 4}
		existingPlain := proto.CloneOf(plain)
		existingPlain.Metadata = &ateapi.ResourceMetadata{Name: "csi-plain", Uid: storedUID, Version: 2}
		client := &fakeCSIDriverClient{
			stored: map[string]*ateapi.CsiDriver{"csi-nfs": existingNFS, "csi-plain": existingPlain},
		}
		if err := registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs, plain}); err != nil {
			t.Fatalf("registerCSIDrivers = %v, want nil", err)
		}
		if client.gets != 2 || client.updates != 0 {
			t.Errorf("gets=%d updates=%d, want 2/0", client.gets, client.updates)
		}
	})

	for _, tc := range []struct {
		name   string
		mutate func(*ateapi.CsiDriver)
	}{
		{name: "controllerEndpoint drift", mutate: func(d *ateapi.CsiDriver) {
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.9", Port: 50052}
		}},
		{name: "tls drift", mutate: func(d *ateapi.CsiDriver) { d.Tls = nil }},
	} {
		t.Run("AlreadyExists "+tc.name+" updates with stored uid and version", func(t *testing.T) {
			existing := proto.CloneOf(nfs)
			existing.Metadata = &ateapi.ResourceMetadata{Name: "csi-nfs", Uid: storedUID, Version: 7}
			tc.mutate(existing)
			client := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{"csi-nfs": existing}}
			if err := registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs}); err != nil {
				t.Fatalf("registerCSIDrivers(%s) = %v, want nil", tc.name, err)
			}
			if client.updates != 1 {
				t.Fatalf("updates = %d, want 1", client.updates)
			}
			if got := client.lastUpd.GetMetadata(); got.GetName() != "csi-nfs" || got.GetUid() != storedUID || got.GetVersion() != 7 {
				t.Errorf("update metadata = %+v, want name=csi-nfs uid=%s version=7", got, storedUID)
			}
			if !csiDriverSpecEqual(client.lastUpd, nfs) {
				t.Errorf("updated spec = %+v, want %+v", client.lastUpd, nfs)
			}
			if nfs.GetMetadata().GetUid() != "" {
				t.Errorf("input driver mutated: uid = %q", nfs.GetMetadata().GetUid())
			}
		})
	}

	t.Run("AlreadyExists immutable driverName mismatch fails", func(t *testing.T) {
		existing := proto.CloneOf(nfs)
		existing.DriverName = "other.csi.k8s.io"
		client := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{"csi-nfs": existing}}
		err := registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs})
		if err == nil || !strings.Contains(err.Error(), "driverName") {
			t.Fatalf("registerCSIDrivers = %v, want driverName mismatch error", err)
		}
		if client.updates != 0 {
			t.Errorf("updates = %d, want 0", client.updates)
		}
	})

	t.Run("FailedPrecondition for conflicting driver_name is not swallowed", func(t *testing.T) {
		other := proto.CloneOf(nfs)
		other.Metadata = &ateapi.ResourceMetadata{Name: "custom-nfs"}
		client := &fakeCSIDriverClient{stored: map[string]*ateapi.CsiDriver{"custom-nfs": other}}
		err := registerCSIDrivers(context.Background(), client, []*ateapi.CsiDriver{nfs})
		if err == nil || status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "nfs.csi.k8s.io") {
			t.Fatalf("registerCSIDrivers = %v, want FailedPrecondition naming driver nfs.csi.k8s.io", err)
		}
		if client.gets != 0 {
			t.Errorf("gets = %d, want 0", client.gets)
		}
	})

	t.Run("propagates non-preview-gate RPC errors", func(t *testing.T) {
		for _, createErr := range []error{
			status.Error(codes.Unavailable, "unavailable"),
			status.Error(codes.PermissionDenied, "permission denied"),
			status.Error(codes.Internal, "internal"),
			status.Error(codes.InvalidArgument, "csi_driver.metadata.atespace: Forbidden"),
			status.Error(codes.InvalidArgument, "csi_driver.tls.server_name: Invalid value: \"bad\""),
		} {
			if err := registerCSIDrivers(context.Background(), &fakeCSIDriverClient{
				stored:    map[string]*ateapi.CsiDriver{},
				createErr: createErr,
			}, []*ateapi.CsiDriver{nfs}); err == nil {
				t.Errorf("create error (%v) = nil, want error", createErr)
			}
		}
		if err := registerCSIDrivers(context.Background(), &fakeCSIDriverClient{
			stored: map[string]*ateapi.CsiDriver{"csi-nfs": nfs},
			getErr: status.Error(codes.Internal, "internal"),
		}, []*ateapi.CsiDriver{nfs}); err == nil {
			t.Error("get error = nil, want error")
		}
		drifted := proto.CloneOf(nfs)
		drifted.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.9", Port: 50052}
		for _, updateErr := range []error{
			status.Error(codes.Aborted, "conflict"),
			status.Error(codes.PermissionDenied, "permission denied"),
			status.Error(codes.InvalidArgument, "csi_driver.metadata.atespace: Forbidden"),
		} {
			if err := registerCSIDrivers(context.Background(), &fakeCSIDriverClient{
				stored:    map[string]*ateapi.CsiDriver{"csi-nfs": drifted},
				updateErr: updateErr,
			}, []*ateapi.CsiDriver{nfs}); err == nil {
				t.Errorf("update error (%v) = nil, want error", updateErr)
			}
		}
	})
}

func TestExternalVolumeClassFromManifest(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot() = %v", err)
	}

	t.Run("checked-in manifests", func(t *testing.T) {
		nfsRaw, err := os.ReadFile(filepath.Join(root, "hack/csi/external-volume-class-nfs.yaml"))
		if err != nil {
			t.Fatalf("read nfs manifest: %v", err)
		}
		nfsClass, err := ExternalVolumeClassFromManifest(nfsRaw)
		if err != nil {
			t.Fatalf("ExternalVolumeClassFromManifest(nfs) = %v", err)
		}
		if nfsClass.GetMetadata().GetName() != "csi-nfs" {
			t.Errorf("nfs metadata.name = %q, want %q", nfsClass.GetMetadata().GetName(), "csi-nfs")
		}
		if nfsClass.GetCsi().GetCsiDriver().GetName() != "csi-nfs" {
			t.Errorf("nfs csi.csiDriver.name = %q, want %q", nfsClass.GetCsi().GetCsiDriver().GetName(), "csi-nfs")
		}
		wantParams := map[string]string{
			"server": "nfs-server.default.svc.cluster.local",
			"share":  "/",
		}
		if got := nfsClass.GetCsi().GetParameters(); len(got) != len(wantParams) || got["server"] != wantParams["server"] || got["share"] != wantParams["share"] {
			t.Errorf("nfs csi.parameters = %v, want %v", got, wantParams)
		}
		if got := nfsClass.GetCsi().GetMountOptions(); len(got) != 1 || got[0] != "nfsvers=4.1" {
			t.Errorf("nfs csi.mountOptions = %v, want [nfsvers=4.1]", got)
		}

		hpRaw, err := os.ReadFile(filepath.Join(root, "hack/csi/external-volume-class-hostpath.yaml"))
		if err != nil {
			t.Fatalf("read hostpath manifest: %v", err)
		}
		hpClass, err := ExternalVolumeClassFromManifest(hpRaw)
		if err != nil {
			t.Fatalf("ExternalVolumeClassFromManifest(hostpath) = %v", err)
		}
		if hpClass.GetMetadata().GetName() != "csi-hostpath" {
			t.Errorf("hostpath metadata.name = %q, want %q", hpClass.GetMetadata().GetName(), "csi-hostpath")
		}
		if hpClass.GetCsi().GetCsiDriver().GetName() != "csi-hostpath" {
			t.Errorf("hostpath csi.csiDriver.name = %q, want %q", hpClass.GetCsi().GetCsiDriver().GetName(), "csi-hostpath")
		}
		if len(hpClass.GetCsi().GetParameters()) != 0 {
			t.Errorf("hostpath csi.parameters = %v, want empty", hpClass.GetCsi().GetParameters())
		}
		if len(hpClass.GetCsi().GetMountOptions()) != 0 {
			t.Errorf("hostpath csi.mountOptions = %v, want empty", hpClass.GetCsi().GetMountOptions())
		}
	})

	errCases := []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: ""},
		{name: "invalid yaml", raw: ":\n  - [unclosed"},
		{name: "unknown field", raw: "metadata:\n  name: csi-nfs\nunknownField: value\n"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ExternalVolumeClassFromManifest([]byte(tc.raw)); err == nil {
				t.Fatalf("ExternalVolumeClassFromManifest(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestExternalVolumeClassesForDriver(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot() = %v", err)
	}
	cfg := &config.Config{Root: root}

	tests := []struct {
		driver string
		want   []string
	}{
		{driver: "none", want: nil},
		{driver: "nfs", want: []string{"csi-nfs"}},
		{driver: "hostpath", want: []string{"csi-hostpath"}},
		{driver: "both", want: []string{"csi-hostpath", "csi-nfs"}},
	}
	for _, tc := range tests {
		t.Run(tc.driver, func(t *testing.T) {
			if err := ValidateCSIDriver(tc.driver); err != nil {
				t.Fatalf("ValidateCSIDriver(%q) = %v", tc.driver, err)
			}
			spec := csiDrivers[tc.driver]
			classes, err := externalVolumeClassesForDriver(cfg, spec)
			if err != nil {
				t.Fatalf("externalVolumeClassesForDriver(%q) = %v", tc.driver, err)
			}
			if len(classes) != len(tc.want) {
				t.Fatalf("len(classes) = %d, want %d", len(classes), len(tc.want))
			}
			for i, name := range tc.want {
				if classes[i].class.GetMetadata().GetName() != name {
					t.Errorf("classes[%d].name = %q, want %q", i, classes[i].class.GetMetadata().GetName(), name)
				}
			}
		})
	}

	t.Run("missing manifest returns error", func(t *testing.T) {
		if err := ValidateCSIDriver("nfs"); err != nil {
			t.Fatalf("ValidateCSIDriver(nfs) = %v", err)
		}
		if _, err := externalVolumeClassesForDriver(&config.Config{Root: t.TempDir()}, csiDrivers["nfs"]); err == nil {
			t.Fatal("externalVolumeClassesForDriver with empty root = nil, want error")
		}
	})
}

func TestRegisterExternalVolumeClassesEarlySkipsAndErrors(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot() = %v", err)
	}

	t.Run("unknown driver returns error", func(t *testing.T) {
		env := &Env{Cfg: &config.Config{Root: root}}
		if err := env.RegisterExternalVolumeClasses(context.Background(), "bogus"); err == nil {
			t.Fatal("RegisterExternalVolumeClasses(bogus) = nil, want error")
		}
	})

	t.Run("driver none skips with gate enabled", func(t *testing.T) {
		env := &Env{Cfg: &config.Config{Root: root, PreviewGates: []string{"ExternalVolumes"}}}
		if err := env.RegisterExternalVolumeClasses(context.Background(), "none"); err != nil {
			t.Fatalf("RegisterExternalVolumeClasses(none) = %v, want nil", err)
		}
	})

	missingDeploymentTests := []struct {
		name   string
		driver string
		gates  []string
	}{
		{name: "nfs empty gates", driver: "nfs", gates: nil},
		{name: "hostpath empty gates", driver: "hostpath", gates: nil},
		{name: "ExternalVolumes gate", driver: "nfs", gates: []string{"ExternalVolumes"}},
		{name: "ALL gate", driver: "both", gates: []string{"ALL"}},
	}
	for _, tc := range missingDeploymentTests {
		t.Run("skips without ate-api-server "+tc.name, func(t *testing.T) {
			env := &Env{
				Cfg:  &config.Config{Root: root, PreviewGates: tc.gates},
				Kube: fakeKube(t),
			}
			if err := env.RegisterExternalVolumeClasses(context.Background(), tc.driver); err != nil {
				t.Fatalf("RegisterExternalVolumeClasses(%q) = %v, want nil", tc.driver, err)
			}
		})
	}
}

type fakeExternalVolumeClassClient struct {
	stored    map[string]*ateapi.ExternalVolumeClass
	createErr error
	getErr    error
	deleteErr error
	creates   int
	gets      int
	deletes   int
}

func (f *fakeExternalVolumeClassClient) CreateExternalVolumeClass(_ context.Context, in *ateapi.CreateExternalVolumeClassRequest, _ ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error) {
	f.creates++
	if f.createErr != nil {
		return nil, f.createErr
	}
	evc := in.GetExternalVolumeClass()
	name := evc.GetMetadata().GetName()
	if _, ok := f.stored[name]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "external volume class %q already exists", name)
	}
	f.stored[name] = evc
	return evc, nil
}

func (f *fakeExternalVolumeClassClient) GetExternalVolumeClass(_ context.Context, in *ateapi.GetExternalVolumeClassRequest, _ ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error) {
	f.gets++
	if f.getErr != nil {
		return nil, f.getErr
	}
	name := in.GetExternalVolumeClass().GetName()
	evc, ok := f.stored[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "external volume class %q not found", name)
	}
	return evc, nil
}

func (f *fakeExternalVolumeClassClient) DeleteExternalVolumeClass(_ context.Context, in *ateapi.DeleteExternalVolumeClassRequest, _ ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error) {
	f.deletes++
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	name := in.GetExternalVolumeClass().GetName()
	evc, ok := f.stored[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "external volume class %q not found", name)
	}
	delete(f.stored, name)
	return evc, nil
}

func TestRegisterExternalVolumeClassesClient(t *testing.T) {
	nfs := &ateapi.ExternalVolumeClass{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"},
		Csi: &ateapi.CsiExternalVolumeClass{
			CsiDriver:    &ateapi.ObjectRef{Name: "csi-nfs"},
			Parameters:   map[string]string{"server": "nfs-server.default.svc.cluster.local", "share": "/"},
			MountOptions: []string{"nfsvers=4.1"},
		},
	}
	hp := &ateapi.ExternalVolumeClass{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-hostpath"},
		Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-hostpath"}},
	}

	t.Run("creates missing classes", func(t *testing.T) {
		client := &fakeExternalVolumeClassClient{stored: map[string]*ateapi.ExternalVolumeClass{}}
		entries := []canonicalExternalVolumeClass{{class: nfs}, {class: hp, recreate: true}}
		if err := registerExternalVolumeClasses(context.Background(), client, entries); err != nil {
			t.Fatalf("registerExternalVolumeClasses = %v, want nil", err)
		}
		if client.creates != 2 || client.gets != 0 || client.deletes != 0 {
			t.Errorf("creates=%d gets=%d deletes=%d, want creates=2 gets=0 deletes=0", client.creates, client.gets, client.deletes)
		}
		if len(client.stored) != 2 {
			t.Errorf("stored %d classes, want 2", len(client.stored))
		}
	})

	t.Run("recreates hostpath class on re-run", func(t *testing.T) {
		stale := &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{Name: "csi-hostpath"},
			Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "old-driver"}},
		}
		client := &fakeExternalVolumeClassClient{
			stored: map[string]*ateapi.ExternalVolumeClass{"csi-hostpath": stale},
		}
		entries := []canonicalExternalVolumeClass{{class: hp, recreate: true}}
		if err := registerExternalVolumeClasses(context.Background(), client, entries); err != nil {
			t.Fatalf("registerExternalVolumeClasses = %v, want nil", err)
		}
		if client.deletes != 1 || client.creates != 2 {
			t.Errorf("deletes=%d creates=%d, want deletes=1 creates=2", client.deletes, client.creates)
		}
		if got := client.stored["csi-hostpath"].GetCsi().GetCsiDriver().GetName(); got != "csi-hostpath" {
			t.Errorf("recreated csiDriver = %q, want %q", got, "csi-hostpath")
		}
	})

	t.Run("skips when server has ExternalVolumes gate disabled", func(t *testing.T) {
		gateErr := status.Error(codes.FailedPrecondition, "/ateapi.v1.Control/CreateExternalVolumeClass requires the ExternalVolumes preview gate and the Ate-Preview-Allowed header")
		client := &fakeExternalVolumeClassClient{
			stored:    map[string]*ateapi.ExternalVolumeClass{},
			createErr: gateErr,
		}
		if err := registerExternalVolumeClasses(context.Background(), client, []canonicalExternalVolumeClass{{class: nfs}}); err != nil {
			t.Fatalf("registerExternalVolumeClasses with gate disabled = %v, want nil", err)
		}
		stale := &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{Name: "csi-hostpath"},
			Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-hostpath"}},
		}
		recreateClient := &fakeExternalVolumeClassClient{
			stored:    map[string]*ateapi.ExternalVolumeClass{"csi-hostpath": stale},
			createErr: gateErr,
		}
		if err := registerExternalVolumeClasses(context.Background(), recreateClient, []canonicalExternalVolumeClass{{class: hp, recreate: true}}); err != nil {
			t.Fatalf("registerExternalVolumeClasses(recreate) with gate disabled = %v, want nil", err)
		}
		if recreateClient.deletes != 0 || recreateClient.stored["csi-hostpath"] == nil {
			t.Errorf("deletes=%d stored=%v, want existing csi-hostpath preserved without delete", recreateClient.deletes, recreateClient.stored["csi-hostpath"])
		}
		otherPrecond := &fakeExternalVolumeClassClient{
			stored:    map[string]*ateapi.ExternalVolumeClass{"csi-hostpath": stale},
			deleteErr: status.Error(codes.FailedPrecondition, "class still referenced"),
		}
		if err := registerExternalVolumeClasses(context.Background(), otherPrecond, []canonicalExternalVolumeClass{{class: hp, recreate: true}}); err == nil {
			t.Fatal("registerExternalVolumeClasses(recreate) with unrelated FailedPrecondition = nil, want error")
		}
	})

	t.Run("idempotent on AlreadyExists with matching spec", func(t *testing.T) {
		client := &fakeExternalVolumeClassClient{
			stored: map[string]*ateapi.ExternalVolumeClass{
				"csi-nfs": {
					Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs", Uid: "uid-1", Version: 3},
					Csi: &ateapi.CsiExternalVolumeClass{
						CsiDriver:    &ateapi.ObjectRef{Name: "csi-nfs"},
						Parameters:   map[string]string{"server": "nfs-server.default.svc.cluster.local", "share": "/"},
						MountOptions: []string{"nfsvers=4.1"},
					},
				},
			},
		}
		if err := registerExternalVolumeClasses(context.Background(), client, []canonicalExternalVolumeClass{{class: nfs}}); err != nil {
			t.Fatalf("registerExternalVolumeClasses = %v, want nil", err)
		}
		if client.gets != 1 {
			t.Errorf("gets = %d, want 1", client.gets)
		}
	})

	mismatchCases := []struct {
		name     string
		existing *ateapi.ExternalVolumeClass
	}{
		{
			name: "driver mismatch",
			existing: &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"},
				Csi: &ateapi.CsiExternalVolumeClass{
					CsiDriver:    &ateapi.ObjectRef{Name: "other-driver"},
					Parameters:   map[string]string{"server": "nfs-server.default.svc.cluster.local", "share": "/"},
					MountOptions: []string{"nfsvers=4.1"},
				},
			},
		},
		{
			name: "parameters mismatch",
			existing: &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"},
				Csi: &ateapi.CsiExternalVolumeClass{
					CsiDriver:    &ateapi.ObjectRef{Name: "csi-nfs"},
					Parameters:   map[string]string{"server": "other-nfs", "share": "/"},
					MountOptions: []string{"nfsvers=4.1"},
				},
			},
		},
		{
			name: "mount options mismatch",
			existing: &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"},
				Csi: &ateapi.CsiExternalVolumeClass{
					CsiDriver:    &ateapi.ObjectRef{Name: "csi-nfs"},
					Parameters:   map[string]string{"server": "nfs-server.default.svc.cluster.local", "share": "/"},
					MountOptions: []string{"nfsvers=4.2"},
				},
			},
		},
	}
	for _, tc := range mismatchCases {
		t.Run("AlreadyExists "+tc.name, func(t *testing.T) {
			client := &fakeExternalVolumeClassClient{
				stored: map[string]*ateapi.ExternalVolumeClass{"csi-nfs": tc.existing},
			}
			if err := registerExternalVolumeClasses(context.Background(), client, []canonicalExternalVolumeClass{{class: nfs}}); err == nil {
				t.Fatalf("registerExternalVolumeClasses(%s) = nil, want error", tc.name)
			}
		})
	}

	t.Run("create error propagated", func(t *testing.T) {
		client := &fakeExternalVolumeClassClient{
			stored:    map[string]*ateapi.ExternalVolumeClass{},
			createErr: status.Error(codes.Unavailable, "unavailable"),
		}
		if err := registerExternalVolumeClasses(context.Background(), client, []canonicalExternalVolumeClass{{class: nfs}}); err == nil {
			t.Fatal("registerExternalVolumeClasses on create error = nil, want error")
		}
	})

	t.Run("get error after AlreadyExists propagated", func(t *testing.T) {
		client := &fakeExternalVolumeClassClient{
			stored: map[string]*ateapi.ExternalVolumeClass{"csi-nfs": nfs},
			getErr: status.Error(codes.Internal, "internal"),
		}
		if err := registerExternalVolumeClasses(context.Background(), client, []canonicalExternalVolumeClass{{class: nfs}}); err == nil {
			t.Fatal("registerExternalVolumeClasses on get error = nil, want error")
		}
	})
}
