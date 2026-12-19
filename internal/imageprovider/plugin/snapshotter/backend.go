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

package snapshotter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/metadata"
)

// defaultConnectParams caps reconnect backoff on the node-local Unix socket
// to a couple of seconds instead of gRPC's 120s default so a restarted
// snapshotter recovers promptly.
var defaultConnectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay:  250 * time.Millisecond,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   2 * time.Second,
	},
	MinConnectTimeout: 20 * time.Second,
}

const (
	// DefaultNamespace is the default containerd namespace sent to the
	// snapshotter.
	DefaultNamespace = "default"

	// containerdNamespaceHeader is the gRPC metadata key for the containerd
	// namespace.
	containerdNamespaceHeader = "containerd-namespace"

	// chainLockStripes is the number of striped mutexes guarding concurrent
	// preparation of shared layer chain IDs.
	chainLockStripes = 256
)

// State is the snapshotter cleanup state persisted in
// plugin.MountedLayers.ProviderState.
type State struct {
	SnapshotKeys []string `json:"snapshotKeys,omitempty"`
}

// MarshalState encodes snapshotKeys into a ProviderState JSON payload for
// Backend.Cleanup. It returns nil when snapshotKeys is empty.
func MarshalState(snapshotKeys []string) json.RawMessage {
	if len(snapshotKeys) == 0 {
		return nil
	}
	b, err := json.Marshal(State{SnapshotKeys: snapshotKeys})
	if err != nil {
		// Marshaling a struct of []string never fails.
		panic(err)
	}
	return b
}

// Option configures a Backend.
type Option func(*Backend)

// WithNamespace sets the containerd namespace sent to the snapshotter.
func WithNamespace(ns string) Option {
	return func(b *Backend) { b.namespace = ns }
}

// WithSnapshotsClient makes the backend use c instead of dialing the
// snapshotter socket.
func WithSnapshotsClient(c snapshotsapi.SnapshotsClient) Option {
	return func(b *Backend) {
		if c != nil {
			b.snapshotsClient = c
		}
	}
}

// Backend integrates plugin.Driver with a containerd remote snapshotter over
// its Unix socket. Pass Backend.Options to plugin.NewDriver, and override
// plugin.WithLayerMounter afterward when a plugin needs custom labels, auth,
// or commit logic.
type Backend struct {
	socket          string
	snapshotterName string
	namespace       string

	mu              sync.Mutex
	closed          bool
	conn            *grpc.ClientConn
	snapshotsClient snapshotsapi.SnapshotsClient
	chainLocks      [chainLockStripes]sync.Mutex
}

// New creates a Backend for the containerd remote snapshotter listening on
// socketPath under snapshotterName.
func New(socketPath, snapshotterName string, opts ...Option) (*Backend, error) {
	b := &Backend{
		socket:          socketPath,
		snapshotterName: snapshotterName,
		namespace:       DefaultNamespace,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	if b.snapshotterName == "" {
		return nil, errors.New("snapshotter name is required")
	}
	if b.socket == "" && b.snapshotsClient == nil {
		return nil, errors.New("snapshotter socket is required")
	}
	if b.socket != "" {
		sockPath := strings.TrimPrefix(b.socket, "unix://")
		if !filepath.IsAbs(sockPath) {
			return nil, fmt.Errorf("snapshotter socket %q must be an absolute path", b.socket)
		}
		b.socket = filepath.Clean(sockPath)
	}
	if b.namespace == "" {
		b.namespace = DefaultNamespace
	}
	return b, nil
}

// Options returns plugin options wiring MountLayers, Probe, Cleanup, and Close
// into a plugin.Driver.
func (b *Backend) Options() []plugin.Option {
	return []plugin.Option{
		plugin.WithLayerMounter(b.MountLayers),
		plugin.WithProbeHook(b.Probe),
		plugin.WithCleanupHook(b.Cleanup),
		plugin.WithCloseHook(b.Close),
	}
}

// Snapshotter returns the configured containerd snapshotter name.
func (b *Backend) Snapshotter() string {
	return b.snapshotterName
}

// WithNamespaceContext sets the containerd namespace header on ctx without
// duplicating an existing value.
func (b *Backend) WithNamespaceContext(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if ok && len(md.Get(containerdNamespaceHeader)) == 1 && md.Get(containerdNamespaceHeader)[0] == b.namespace {
		return ctx
	}
	if ok {
		md = md.Copy()
	} else {
		md = metadata.New(nil)
	}
	md.Set(containerdNamespaceHeader, b.namespace)
	return metadata.NewOutgoingContext(ctx, md)
}

// AcquireChainLock returns the mutex for chainID. Hold it around the Stat and
// Prepare of a layer, so images that share base layers do not prepare them
// twice. Locks are striped across 256 mutexes, so callers must hold at most
// one chain lock at a time to avoid self-deadlock.
func (b *Backend) AcquireChainLock(chainID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(chainID))
	return &b.chainLocks[h.Sum32()%chainLockStripes]
}

// Client returns the snapshots client, dialing the socket on first use. It
// returns plugin.ErrClosed after Close.
func (b *Backend) Client() (snapshotsapi.SnapshotsClient, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, plugin.ErrClosed
	}
	if b.snapshotsClient != nil {
		return b.snapshotsClient, nil
	}
	conn, err := b.dial()
	if err != nil {
		return nil, err
	}
	b.conn = conn
	b.snapshotsClient = snapshotsapi.NewSnapshotsClient(conn)
	return b.snapshotsClient, nil
}

// dial creates a connection to the snapshotter socket that sends the
// containerd namespace on every call.
func (b *Backend) dial() (*grpc.ClientConn, error) {
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(b.WithNamespaceContext(ctx), method, req, reply, cc, opts...)
	}
	conn, err := grpc.NewClient("unix://"+b.socket,
		grpc.WithTransportCredentials(local.NewCredentials()),
		grpc.WithConnectParams(defaultConnectParams),
		grpc.WithUnaryInterceptor(interceptor),
	)
	if err != nil {
		return nil, fmt.Errorf("creating client for snapshotter socket %s: %w", b.socket, err)
	}
	return conn, nil
}

// Cleanup removes the snapshotter views recorded in state. It implements
// plugin.CleanupHookFunc.
func (b *Backend) Cleanup(ctx context.Context, state json.RawMessage) {
	if len(state) == 0 {
		return
	}
	var s State
	if err := json.Unmarshal(state, &s); err != nil {
		slog.WarnContext(ctx, "Failed to decode snapshotter cleanup state",
			slog.String("snapshotter", b.snapshotterName),
			slog.Any("err", err))
		return
	}
	if len(s.SnapshotKeys) == 0 {
		return
	}
	snapClient, err := b.Client()
	if err != nil {
		slog.WarnContext(ctx, "Failed to connect to snapshotter to remove snapshots",
			slog.String("snapshotter", b.snapshotterName),
			slog.Any("err", err))
		return
	}
	nsCtx := b.WithNamespaceContext(ctx)
	for _, key := range s.SnapshotKeys {
		RemoveSnapshot(nsCtx, snapClient, b.snapshotterName, key)
	}
}

// Close closes the snapshotter gRPC connection, if any. It is idempotent and
// implements plugin.CloseHookFunc.
func (b *Backend) Close() error {
	b.mu.Lock()
	b.closed = true
	conn := b.conn
	b.conn = nil
	b.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}
