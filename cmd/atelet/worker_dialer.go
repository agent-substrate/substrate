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

package main

import (
	"go.ate.dev/substrate/internal/grpcpool"
	"go.ate.dev/substrate/internal/nodepath"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// workerSocketPath resolves a pod UID to the worker socket atelet dials. A
// variable because the real path is rooted at the node's BasePath, which a
// test cannot serve on.
var workerSocketPath = nodepath.WorkerSocketPath

// WorkerDialer manages pooled gRPC connections to local worker pods.
type WorkerDialer struct {
	conns *grpcpool.Pool[string]
}

// newWorkerDialer builds a bounded connection pool for local worker pods.
func newWorkerDialer(size int) *WorkerDialer {
	return &WorkerDialer{
		conns: grpcpool.New(
			size,
			func(podUID string) (string, error) {
				return "unix://" + workerSocketPath(podUID), nil
			},
			func(string) ([]grpc.DialOption, error) {
				return []grpc.DialOption{
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
				}, nil
			},
		),
	}
}

// Close closes every idle worker connection and rejects future dials. Active
// connections close when their callers invoke release.
func (d *WorkerDialer) Close() {
	d.conns.Close()
}

// DialWorkerPod returns a pooled gRPC connection to the worker pod along with
// an idempotent release function.
func (d *WorkerDialer) DialWorkerPod(podUID string) (*grpc.ClientConn, func(), error) {
	return d.conns.Acquire(podUID)
}
