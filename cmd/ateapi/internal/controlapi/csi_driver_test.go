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

package controlapi

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/internal/volume/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testCSIServer struct {
	csipb.UnimplementedIdentityServer
	csipb.UnimplementedControllerServer
	driverName  string
	volumeID    string
	onGetPlugin func()
}

func (s *testCSIServer) GetPluginInfo(context.Context, *csipb.GetPluginInfoRequest) (*csipb.GetPluginInfoResponse, error) {
	if s.onGetPlugin != nil {
		s.onGetPlugin()
	}
	return &csipb.GetPluginInfoResponse{Name: s.driverName, VendorVersion: "v1.0.0"}, nil
}

func (s *testCSIServer) CreateVolume(context.Context, *csipb.CreateVolumeRequest) (*csipb.CreateVolumeResponse, error) {
	return &csipb.CreateVolumeResponse{Volume: &csipb.Volume{VolumeId: s.volumeID}}, nil
}

func startTestCSIServer(t *testing.T, driverName, volumeID string, onGetPlugin func()) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	srv := grpc.NewServer()
	impl := &testCSIServer{driverName: driverName, volumeID: volumeID, onGetPlugin: onGetPlugin}
	csipb.RegisterIdentityServer(srv, impl)
	csipb.RegisterControllerServer(srv, impl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop(); _ = lis.Close() })
	return "tcp://" + lis.Addr().String()
}

type faultyServiceStore struct {
	serviceStore
	err error
}

func (f *faultyServiceStore) GetCSIDriverByDriverName(ctx context.Context, driverName string) (*ateapi.CsiDriver, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.serviceStore.GetCSIDriverByDriverName(ctx, driverName)
}

func cleanupCSIPlugins(t *testing.T, svc *RPCService) *RPCService {
	t.Helper()
	t.Cleanup(svc.Close)
	return svc
}

func assertPluginClosed(t *testing.T, plugin volume.VolumePluginControlPlane) {
	t.Helper()
	_, err := plugin.CreateVolume(t.Context(), volume.CreateVolumeRequest{Name: "closed", CapacityBytes: 1 << 20})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("CreateVolume() on evicted plugin = %v (code %v), want %v", err, status.Code(err), codes.Canceled)
	}
}

func mustGetCSIPlugin(t *testing.T, svc *RPCService, driverName, wantVolID string) *csi.Plugin {
	t.Helper()
	got, release, err := svc.GetPlugin(t.Context(), driverName)
	plugin, ok := got.(*csi.Plugin)
	if err != nil || !ok || release == nil {
		t.Fatalf("GetPlugin(%q) = (%T, %p, %v), want (*csi.Plugin, non-nil release, nil)", driverName, got, release, err)
	}
	defer release()
	if resp, err := plugin.CreateVolume(t.Context(), volume.CreateVolumeRequest{Name: "vol", CapacityBytes: 1 << 20}); err != nil || resp.VolumeID != wantVolID {
		t.Fatalf("CreateVolume() = (%q, %v), want (%q, nil)", resp.VolumeID, err, wantVolID)
	}
	return plugin
}

func mustGetSamePlugin(t *testing.T, svc *RPCService, driverName, wantVolID string, want *csi.Plugin) {
	t.Helper()
	if got := mustGetCSIPlugin(t, svc, driverName, wantVolID); got != want {
		t.Fatalf("GetPlugin(%q) = %p, want preserved %p", driverName, got, want)
	}
}
func mustGetSwappedPlugin(t *testing.T, svc *RPCService, driverName, wantVolID string, prev *csi.Plugin) *csi.Plugin {
	t.Helper()
	got := mustGetCSIPlugin(t, svc, driverName, wantVolID)
	if got == prev {
		t.Fatalf("GetPlugin(%q) returned stale %p", driverName, prev)
	}
	assertPluginClosed(t, prev)
	return got
}
func mustFailGetPlugin(t *testing.T, svc *RPCService, driverName string, wantErr error, wantSubstr string) {
	t.Helper()
	_, _, err := svc.GetPlugin(t.Context(), driverName)
	if err == nil || errors.Is(err, store.ErrNotFound) || (wantErr != nil && !errors.Is(err, wantErr)) || !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("GetPlugin(%q) error = %v, want non-store.ErrNotFound matching (%v, %q)", driverName, err, wantErr, wantSubstr)
	}
}

func parseTestEndpoint(t *testing.T, ep string) *ateapi.CsiDriverEndpoint {
	t.Helper()
	addr := strings.TrimPrefix(ep, "tcp://")
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", ep, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("Atoi(%q): %v", portStr, err)
	}
	return &ateapi.CsiDriverEndpoint{Host: host, Port: int32(port)}
}

func mustCreateDriver(t *testing.T, st store.Interface, name, driverName, ep string) *ateapi.CsiDriver {
	t.Helper()
	driver := &ateapi.CsiDriver{Metadata: &ateapi.ResourceMetadata{Name: name}, DriverName: driverName, ControllerEndpoint: parseTestEndpoint(t, ep)}
	created, err := st.CreateCSIDriver(t.Context(), driver)
	if err != nil {
		t.Fatalf("CreateCSIDriver(%q) error = %v", name, err)
	}
	t.Cleanup(func() { _, _ = st.DeleteCSIDriver(context.Background(), name, store.Precondition{}) })
	return created
}
func mustUpdateDriver(t *testing.T, st store.Interface, prev *ateapi.CsiDriver, ep string, tls *ateapi.CsiDriverTlsConfig) *ateapi.CsiDriver {
	t.Helper()
	parsed := parseTestEndpoint(t, ep)
	updated, err := st.UpdateCSIDriver(t.Context(), prev.GetMetadata().GetName(), store.PreconditionFrom(prev), func(driver *ateapi.CsiDriver) error {
		driver.ControllerEndpoint, driver.Tls = parsed, tls
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateCSIDriver(%q) error = %v", prev.GetMetadata().GetName(), err)
	}
	return updated
}
func mustDeleteDriver(t *testing.T, st store.Interface, name string) {
	t.Helper()
	if _, err := st.DeleteCSIDriver(t.Context(), name, store.Precondition{}); err != nil {
		t.Fatalf("DeleteCSIDriver(%q) error = %v", name, err)
	}
}

func TestRPCServiceGetPlugin(t *testing.T) {
	st := storetest.SetupPostgresPersistence(t)
	ctx := t.Context()

	t.Run("static override and cache key fields", func(t *testing.T) {
		baseEP := &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 9000}
		base := &ateapi.CsiDriver{Metadata: &ateapi.ResourceMetadata{Name: "a", Uid: "u1", Version: 1}, ControllerEndpoint: baseEP}
		same := &ateapi.CsiDriver{Metadata: &ateapi.ResourceMetadata{Name: "b", Uid: "u2", Version: 9}, ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 9000}}
		if newCSIPluginCacheKey(base) != newCSIPluginCacheKey(same) {
			t.Fatalf("newCSIPluginCacheKey() differed across metadata")
		}
		for _, tls := range []*ateapi.CsiDriverTlsConfig{{}, {ServerName: "s"}} {
			if newCSIPluginCacheKey(base) == newCSIPluginCacheKey(&ateapi.CsiDriver{ControllerEndpoint: baseEP, Tls: tls}) {
				t.Fatalf("newCSIPluginCacheKey() did not distinguish %v", tls)
			}
		}
		if newCSIPluginCacheKey(base) == newCSIPluginCacheKey(&ateapi.CsiDriver{ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "127.0.0.2", Port: 9000}}) {
			t.Fatalf("newCSIPluginCacheKey() did not distinguish controller_endpoint.host")
		}
		if newCSIPluginCacheKey(base) == newCSIPluginCacheKey(&ateapi.CsiDriver{ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 9001}}) {
			t.Fatalf("newCSIPluginCacheKey() did not distinguish controller_endpoint.port")
		}
		staticPlugin := volume.NewMockVolumePlugin()
		plugins := map[string]volume.VolumePluginControlPlane{"nfs.csi.k8s.io": staticPlugin}
		svc, _ := NewRPCService(nil, nil, nil, nil, nil, "", plugins, nil, "", nil, nil, "", preview.NewForTest(t))
		svc.impl = &faultyServiceStore{err: errors.New("unexpected store call")}
		delete(plugins, "nfs.csi.k8s.io")
		got, release, err := svc.GetPlugin(ctx, "nfs.csi.k8s.io")
		if err != nil || got != staticPlugin || release == nil {
			t.Fatalf("GetPlugin() = (%v, %p, %v), want static override", got, release, err)
		}
		release()
	})

	t.Run("postgres lookup, no-op update reuse, failed dial preserves plugin, swap, and delete", func(t *testing.T) {
		const cfgName, driverName = "csi-nfs", "nfs.csi.k8s.io"
		ep1, ep2 := startTestCSIServer(t, driverName, "vol-ep1", nil), startTestCSIServer(t, driverName, "vol-ep2", nil)
		rpcSvc, _ := NewRPCService(st, nil, nil, nil, nil, "", nil, nil, "", nil, nil, "", preview.NewForTest(t))
		svc := cleanupCSIPlugins(t, rpcSvc)
		v1 := mustCreateDriver(t, st, cfgName, driverName, ep1)
		p1 := mustGetCSIPlugin(t, svc, driverName, "vol-ep1")
		v2 := mustUpdateDriver(t, st, v1, ep1, nil)
		mustGetSamePlugin(t, svc, driverName, "vol-ep1", p1)
		mustUpdateDriver(t, st, v2, ep2, nil)
		p2 := mustGetSwappedPlugin(t, svc, driverName, "vol-ep2", p1)
		mustDeleteDriver(t, st, cfgName)
		recreated := mustCreateDriver(t, st, cfgName, driverName, ep1)
		p3 := mustGetSwappedPlugin(t, svc, driverName, "vol-ep1", p2)

		// Failed dial (bad TLS or unreachable endpoint) must preserve working cached plugin p3.
		withTLS := mustUpdateDriver(t, st, recreated, ep1, &ateapi.CsiDriverTlsConfig{ServerName: "csi-nfs.kube-system.svc"})
		mustFailGetPlugin(t, svc, driverName, nil, "TLS")
		if resp, err := p3.CreateVolume(ctx, volume.CreateVolumeRequest{Name: "still-open", CapacityBytes: 1 << 20}); err != nil || resp.VolumeID != "vol-ep1" {
			t.Fatalf("p3 closed after failed dial: (%q, %v)", resp.VolumeID, err)
		}
		reverted := mustUpdateDriver(t, st, withTLS, ep1, nil)
		mustGetSamePlugin(t, svc, driverName, "vol-ep1", p3)

		mustUpdateDriver(t, st, reverted, ep2, nil)
		p4 := mustGetSwappedPlugin(t, svc, driverName, "vol-ep2", p3)
		mustDeleteDriver(t, st, cfgName)
		mustFailGetPlugin(t, svc, driverName, nil, "not found")
		assertPluginClosed(t, p4)
		if len(svc.csiPlugins) != 0 {
			t.Fatalf("len(csiPlugins) = %d, want 0", len(svc.csiPlugins))
		}
	})

	t.Run("in-flight lease stays open across config update and delete until released", func(t *testing.T) {
		const cfgName, driverName = "csi-lease", "lease.csi.k8s.io"
		ep1, ep2 := startTestCSIServer(t, driverName, "vol-lease-1", nil), startTestCSIServer(t, driverName, "vol-lease-2", nil)
		rpcSvc, _ := NewRPCService(st, nil, nil, nil, nil, "", nil, nil, "", nil, nil, "", preview.NewForTest(t))
		svc := cleanupCSIPlugins(t, rpcSvc)
		v1 := mustCreateDriver(t, st, cfgName, driverName, ep1)

		leased1, release1, err := svc.GetPlugin(ctx, driverName)
		if err != nil {
			t.Fatalf("GetPlugin(ep1) = %v", err)
		}
		mustUpdateDriver(t, st, v1, ep2, nil)
		p2 := mustGetCSIPlugin(t, svc, driverName, "vol-lease-2")
		if p2 == leased1 {
			t.Fatal("GetPlugin(ep2) did not swap plugin")
		}
		if resp, err := leased1.CreateVolume(ctx, volume.CreateVolumeRequest{Name: "inflight-1", CapacityBytes: 1 << 20}); err != nil || resp.VolumeID != "vol-lease-1" {
			t.Fatalf("in-flight lease closed on config update: (%q, %v)", resp.VolumeID, err)
		}
		release1()
		release1() // idempotent
		assertPluginClosed(t, leased1)

		leased2, release2, err := svc.GetPlugin(ctx, driverName)
		if err != nil {
			t.Fatalf("GetPlugin(ep2) = %v", err)
		}
		mustDeleteDriver(t, st, cfgName)
		mustFailGetPlugin(t, svc, driverName, nil, "not found")
		if resp, err := leased2.CreateVolume(ctx, volume.CreateVolumeRequest{Name: "inflight-2", CapacityBytes: 1 << 20}); err != nil || resp.VolumeID != "vol-lease-2" {
			t.Fatalf("in-flight lease closed on config delete: (%q, %v)", resp.VolumeID, err)
		}
		release2()
		assertPluginClosed(t, leased2)
	})

	t.Run("missing config and nil store return error", func(t *testing.T) {
		const driverName = "pd.csi.storage.gke.io"
		rpcSvc, _ := NewRPCService(st, nil, nil, nil, nil, "", nil, nil, "", nil, nil, "", preview.NewForTest(t))
		svc := cleanupCSIPlugins(t, rpcSvc)
		mustFailGetPlugin(t, svc, driverName, nil, "not found")
		nilImplSvc := cleanupCSIPlugins(t, &RPCService{})
		mustFailGetPlugin(t, nilImplSvc, driverName, nil, "store not configured")
	})

	t.Run("transient store error fails loudly without eviction", func(t *testing.T) {
		const driverName = "lustre.csi.storage.gke.io"
		epPG := startTestCSIServer(t, driverName, "vol-lustre-pg", nil)
		faulty := &faultyServiceStore{serviceStore: newServiceImpl(st, nil, preview.NewForTest(t))}
		svc := cleanupCSIPlugins(t, &RPCService{impl: faulty})
		mustCreateDriver(t, st, "csi-lustre", driverName, epPG)
		cachedPlugin := mustGetCSIPlugin(t, svc, driverName, "vol-lustre-pg")

		dbErr := errors.New("database connection lost")
		faulty.err = dbErr
		mustFailGetPlugin(t, svc, driverName, dbErr, "")
		if resp, err := cachedPlugin.CreateVolume(ctx, volume.CreateVolumeRequest{Name: "v", CapacityBytes: 1 << 20}); err != nil || resp.VolumeID != "vol-lustre-pg" {
			t.Fatalf("cachedPlugin.CreateVolume() during store error = (%q, %v)", resp.VolumeID, err)
		}
		faulty.err = nil
		mustGetSamePlugin(t, svc, driverName, "vol-lustre-pg", cachedPlugin)
	})

	for _, mode := range []string{"update", "recreate", "delete", "close"} {
		t.Run("concurrent slow dial vs "+mode, func(t *testing.T) {
			cfgName, driver := "csi-race-"+mode, "race-"+mode+".csi.k8s.io"
			enteredEp1, releaseEp1 := make(chan struct{}), make(chan struct{})
			var once sync.Once
			ep1 := startTestCSIServer(t, driver, "vol-v1", func() { once.Do(func() { close(enteredEp1); <-releaseEp1 }) })
			ep2 := startTestCSIServer(t, driver, "vol-v2", nil)
			rpcSvc, _ := NewRPCService(st, nil, nil, nil, nil, "", nil, nil, "", nil, nil, "", preview.NewForTest(t))
			svc := cleanupCSIPlugins(t, rpcSvc)
			created := mustCreateDriver(t, st, cfgName, driver, ep1)
			var gotPlugin volume.VolumePluginControlPlane
			var gotRelease func()
			var gotErr error
			var wg sync.WaitGroup
			wg.Go(func() { gotPlugin, gotRelease, gotErr = svc.GetPlugin(ctx, driver) })
			<-enteredEp1
			var wantPlugin *csi.Plugin
			switch mode {
			case "update":
				mustUpdateDriver(t, st, created, ep2, nil)
				wantPlugin = mustGetCSIPlugin(t, svc, driver, "vol-v2")
			case "recreate":
				mustDeleteDriver(t, st, cfgName)
				mustCreateDriver(t, st, cfgName, driver, ep2)
				wantPlugin = mustGetCSIPlugin(t, svc, driver, "vol-v2")
			case "delete":
				mustDeleteDriver(t, st, cfgName)
				mustFailGetPlugin(t, svc, driver, nil, "not found")
			case "close":
				svc.Close()
			}
			close(releaseEp1)
			wg.Wait()
			if gotRelease != nil {
				defer gotRelease()
			}
			if mode == "close" {
				if !errors.Is(gotErr, errServiceClosed) || gotPlugin != nil || len(svc.csiPlugins) != 0 {
					t.Fatalf("concurrent GetPlugin() during Close() = (%v, %v), slots = %d; want (nil, errServiceClosed) and 0 slots", gotPlugin, gotErr, len(svc.csiPlugins))
				}
				mustFailGetPlugin(t, svc, driver, errServiceClosed, "")
				return
			}
			if mode == "delete" {
				if gotErr == nil || errors.Is(gotErr, store.ErrNotFound) || !strings.Contains(gotErr.Error(), "not found") || len(svc.csiPlugins) != 0 {
					t.Fatalf("concurrent GetPlugin() = (%v, %v), slots = %d; want non-store.ErrNotFound not-found error and 0 slots", gotPlugin, gotErr, len(svc.csiPlugins))
				}
				return
			}
			if gotErr != nil || gotPlugin != wantPlugin || svc.csiPlugins[driver] == nil || svc.csiPlugins[driver].plugin != wantPlugin {
				t.Fatalf("concurrent GetPlugin() = (%v, %v), cached = %v; want (%v, nil)", gotPlugin, gotErr, svc.csiPlugins[driver], wantPlugin)
			}
		})
	}
}
