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

package deviceplugin

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"google.golang.org/grpc"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

// Each resource gets its own sockets in the directory kubelet watches, and two
// resources never collide on one filename.
func TestSocketPathsAreDistinctAndInKubeletDir(t *testing.T) {
	kvm := New(HostDevice{ResourceName: "ate.dev/kvm", Path: "/dev/kvm"})
	other := New(HostDevice{ResourceName: "ate.dev/other", Path: "/dev/other"})

	if kvm.socketPrefix == other.socketPrefix {
		t.Errorf("socket prefixes collide: %q", kvm.socketPrefix)
	}
	for _, p := range []*Plugin{kvm, other} {
		socket := p.newSocket()
		if got := filepath.Dir(socket) + "/"; got != pluginapi.DevicePluginPath {
			t.Errorf("socket %q is not in %q", socket, pluginapi.DevicePluginPath)
		}
		if filepath.Ext(socket) != ".sock" {
			t.Errorf("socket %q should end in .sock", socket)
		}
	}
}

// removeSockets removes only our own sockets, not those of a resource whose
// name extends ours.
func TestRemoveSocketsKeepsOtherResources(t *testing.T) {
	dir := t.TempDir()
	prefix := filepath.Join(dir, socketPrefix("ate.dev/kvm"))
	ours := prefix + rand.Text() + ".sock"
	others := []string{
		filepath.Join(dir, socketPrefix("ate.dev/kvm-gpu")+rand.Text()+".sock"),
		filepath.Join(dir, "kubelet.sock"),
	}
	for _, path := range append(others, ours) {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := removeSockets(prefix); err != nil {
		t.Fatalf("removeSockets() = %v", err)
	}
	if _, err := os.Stat(ours); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%q still exists, err = %v", ours, err)
	}
	for _, path := range others {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("%q was removed: %v", path, err)
		}
	}
}

// The advertised count must stay far above any max-pods-per-node setting, or
// kubelet would report the resource exhausted and stop scheduling workers.
func TestDeviceCountExceedsMaxPodsPerNode(t *testing.T) {
	// The largest supported max-pods values are in the low hundreds.
	const highestRealisticMaxPods = 256
	if deviceCount <= highestRealisticMaxPods {
		t.Errorf("deviceCount = %d, want well above %d", deviceCount, highestRealisticMaxPods)
	}
	p := New(HostDevice{ResourceName: "ate.dev/kvm", Path: "/dev/kvm"})
	if len(p.devices) != deviceCount {
		t.Errorf("advertised %d devices, want %d", len(p.devices), deviceCount)
	}
	seen := make(map[string]bool, len(p.devices))
	for _, d := range p.devices {
		if seen[d.ID] {
			t.Fatalf("duplicate device ID %q", d.ID)
		}
		seen[d.ID] = true
		if d.Health != pluginapi.Healthy {
			t.Errorf("device %q health = %q, want %q", d.ID, d.Health, pluginapi.Healthy)
		}
	}
}

// Allocate must hand back exactly the one device node, read/write but not
// mknod, once per requested container.
func TestAllocateReturnsOnlyTheRequestedDevice(t *testing.T) {
	p := New(HostDevice{ResourceName: "ate.dev/kvm", Path: "/dev/kvm"})

	resp, err := p.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIds: []string{"kvm-0"}},
			{DevicesIds: []string{"kvm-1"}},
		},
	})
	if err != nil {
		t.Fatalf("Allocate() error = %v", err)
	}
	if got := len(resp.GetContainerResponses()); got != 2 {
		t.Fatalf("got %d container responses, want 2", got)
	}
	for i, cr := range resp.GetContainerResponses() {
		devs := cr.GetDevices()
		if len(devs) != 1 {
			t.Fatalf("container %d: got %d devices, want 1", i, len(devs))
		}
		d := devs[0]
		if d.GetHostPath() != "/dev/kvm" || d.GetContainerPath() != "/dev/kvm" {
			t.Errorf("container %d: paths = %q -> %q, want /dev/kvm both", i, d.GetHostPath(), d.GetContainerPath())
		}
		if d.GetPermissions() != "rw" {
			t.Errorf("container %d: permissions = %q, want rw (no mknod)", i, d.GetPermissions())
		}
	}
}

// atelet advertises ate.dev/hypervisor for whichever hypervisor device the
// node has, and ate.dev/kvm only for /dev/kvm. Allocate hands out only that
// device, so the worker sees one and detects its backend.
func TestHypervisorDevices(t *testing.T) {
	tests := []struct {
		name    string
		present []string
		want    []HostDevice
	}{
		{"kvm only", []string{"kvm"}, []HostDevice{
			{ResourceName: ResourceHypervisor, Path: "/dev/kvm"},
			{ResourceName: ResourceKVM, Path: "/dev/kvm"},
		}},
		{"mshv only", []string{"mshv"}, []HostDevice{
			{ResourceName: ResourceHypervisor, Path: "/dev/mshv"},
		}},
		{"both", []string{"kvm", "mshv"}, []HostDevice{
			{ResourceName: ResourceHypervisor, Path: "/dev/kvm"},
			{ResourceName: ResourceKVM, Path: "/dev/kvm"},
		}},
		{"neither", nil, nil},
		{"regular file named kvm", nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			devRoot := t.TempDir()
			// Symlinks to /dev/null stand in for the devices: Present follows
			// them to a character device.
			for _, name := range tt.present {
				if err := os.Symlink("/dev/null", filepath.Join(devRoot, name)); err != nil {
					t.Fatalf("setup: %v", err)
				}
			}
			if tt.name == "regular file named kvm" {
				if err := os.WriteFile(filepath.Join(devRoot, "kvm"), nil, 0o600); err != nil {
					t.Fatalf("setup: %v", err)
				}
			}
			got := HypervisorDevices(devRoot)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("HypervisorDevices() = %+v, want %+v", got, tt.want)
			}
			for _, dev := range got {
				resp, err := New(dev).Allocate(t.Context(), &pluginapi.AllocateRequest{
					ContainerRequests: []*pluginapi.ContainerAllocateRequest{{}},
				})
				if err != nil {
					t.Fatalf("Allocate: %v", err)
				}
				devs := resp.GetContainerResponses()[0].GetDevices()
				if len(devs) != 1 || devs[0].GetHostPath() != dev.Path {
					t.Errorf("%s Allocate devices = %v, want only %s", dev.ResourceName, devs, dev.Path)
				}
			}
		})
	}
}

// A regular file at the device path is not a device; advertising it would grant
// a meaningless resource.
func TestPresentRejectsNonDevice(t *testing.T) {
	regular := filepath.Join(t.TempDir(), "kvm")
	if err := os.WriteFile(regular, nil, 0o600); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if (HostDevice{ResourceName: "ate.dev/kvm", Path: "/dev/kvm"}).Present(filepath.Dir(regular)) {
		t.Errorf("Present() = true for a regular file at %q", regular)
	}
}

// ListAndWatch sends the full device list, then holds the stream open until the
// stream context is cancelled (kubelet keeps it open for the plugin's lifetime).
func TestListAndWatchSendsDevicesThenBlocks(t *testing.T) {
	p := New(HostDevice{ResourceName: "ate.dev/kvm", Path: "/dev/kvm"})
	ctx, cancel := context.WithCancel(context.Background())
	stream := &fakeListAndWatchStream{ctx: ctx, sent: make(chan []*pluginapi.Device, 1)}

	done := make(chan error, 1)
	go func() { done <- p.ListAndWatch(&pluginapi.Empty{}, stream) }()

	// The first send happens immediately; wait for it rather than sleeping.
	select {
	case got := <-stream.sent:
		if len(got) != deviceCount {
			t.Errorf("sent %d devices, want %d", len(got), deviceCount)
		}
	case err := <-done:
		t.Fatalf("ListAndWatch returned before sending: %v", err)
	}

	select {
	case err := <-done:
		t.Fatalf("ListAndWatch returned while the stream was open: %v", err)
	default:
	}

	cancel()
	if err := <-done; err != nil {
		t.Errorf("ListAndWatch() after cancel = %v, want nil", err)
	}
}

// Only a Create for a kubelet socket other than the one we registered with
// is a restart; one already queued for that same socket is stale.
func TestKubeletRestartedIgnoresStaleCreate(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "kubelet.sock")
	if err := os.WriteFile(socket, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	registered, err := os.Stat(socket)
	if err != nil {
		t.Fatal(err)
	}
	create := fsnotify.Event{Name: socket, Op: fsnotify.Create}

	if kubeletRestarted(create, socket, registered) {
		t.Error("kubeletRestarted() = true for a Create of the registered socket")
	}
	if kubeletRestarted(fsnotify.Event{Name: filepath.Join(dir, "other.sock"), Op: fsnotify.Create}, socket, registered) {
		t.Error("kubeletRestarted() = true for another socket")
	}
	if kubeletRestarted(fsnotify.Event{Name: socket, Op: fsnotify.Write}, socket, registered) {
		t.Error("kubeletRestarted() = true for a Write")
	}
	if !kubeletRestarted(create, socket, nil) {
		t.Error("kubeletRestarted() = false with no registered socket")
	}

	// kubelet restarting unlinks and recreates its socket
	if err := os.Remove(socket); err != nil {
		t.Fatal(err)
	}
	if !kubeletRestarted(create, socket, registered) {
		t.Error("kubeletRestarted() = false with the socket gone")
	}
	if err := os.WriteFile(socket, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// the inode may be reused, so only mtime tells them apart
	later := registered.ModTime().Add(time.Second)
	if err := os.Chtimes(socket, later, later); err != nil {
		t.Fatal(err)
	}
	if !kubeletRestarted(create, socket, registered) {
		t.Error("kubeletRestarted() = false for a recreated socket")
	}
}

type fakeListAndWatchStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent chan []*pluginapi.Device
}

func (f *fakeListAndWatchStream) Context() context.Context { return f.ctx }

func (f *fakeListAndWatchStream) Send(resp *pluginapi.ListAndWatchResponse) error {
	f.sent <- resp.GetDevices()
	return nil
}
