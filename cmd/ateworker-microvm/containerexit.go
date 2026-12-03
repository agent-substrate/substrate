//go:build linux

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
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"

	"github.com/containerd/ttrpc"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/resources"
)

// processWaiter is the slice of *kata.AgentClient that the container exit
// watch needs.
type processWaiter interface {
	WaitProcess(ctx context.Context, containerID, execID string) (int32, error)
}

// watchContainer forwards the container's stdout and stderr to the pod's log
// through the actor logger, and logs the container's exit if it exits while
// the microVM stays up.
//
// The calls on ac have no deadline, so they outlive the RPC that started them.
// They end when the container has exited and its output has ended, or when ac
// is closed (by teardownActor, or on a failed boot or restore). Close waits
// for them.
func (s *AteWorkerService) watchContainer(ac *agentConn, a resources.ActorAttribution, containerID, containerName string) {
	ctx := context.Background()
	stdout := kata.NewStdioReader(ctx, ac.AgentClient, containerID, containerID, false)
	stderr := kata.NewStdioReader(ctx, ac.AgentClient, containerID, containerID, true)
	s.watchStreams(&ac.logWG, stdout, stderr, ac, a, containerID, containerName)
}

// watchStreams forwards the container's two output streams, and logs the
// container's exit after both end. The streams end when the container's
// processes have closed them or exited. wg counts the two goroutines.
func (s *AteWorkerService) watchStreams(wg *sync.WaitGroup, stdout, stderr io.Reader, agent processWaiter, a resources.ActorAttribution, containerID, containerName string) {
	stderrEnded := make(chan struct{})
	wg.Go(func() {
		defer close(stderrEnded)
		s.actorLogger.WrapContainerLogs(stderr, a, containerName, semconv.LogIostreamStderr.Value.AsString())
	})
	wg.Go(func() {
		s.actorLogger.WrapContainerLogs(stdout, a, containerName, semconv.LogIostreamStdout.Value.AsString())
		<-stderrEnded
		s.logContainerExit(agent, a, containerID, containerName)
	})
}

// logContainerExit logs the container's exit. Call it after the container's
// output ends: the guest agent drops the output that is still in the pipes
// when a wait collects the exit, so a wait that is in progress at the exit
// cuts the container's last lines.
func (s *AteWorkerService) logContainerExit(agent processWaiter, a resources.ActorAttribution, containerID, containerName string) {
	// The agent keeps the exit status until a wait collects it, so this
	// returns at once for a process that exited. It blocks for a container
	// that closed its own stdout and stderr and still runs.
	code, err := agent.WaitProcess(context.Background(), containerID, containerID)
	switch {
	case err == nil:
	case errors.Is(err, ttrpc.ErrClosed):
		// A teardown, or the microVM died, which watchVM reports.
		return
	case status.Code(err) == codes.NotFound:
		// An earlier wait collected the exit: this watch before a suspend,
		// or the graceful shutdown.
		return
	default:
		slog.LogAttrs(context.Background(), slog.LevelWarn, "Cannot tell if the container exited",
			append(ateattr.ActorLogAttrs(a), slog.String("container", containerName), slog.Any("err", err))...)
		return
	}
	// A wait that succeeds is an exit of the container itself. A suspend or a
	// terminate sends no signal into the guest: it closes the connection,
	// which fails the wait. Only the graceful shutdown stops the workloads.
	if s.shuttingDown.Load() {
		return
	}
	s.actorLogger.EmitContainerExit(a, actorlog.ContainerExit{Container: containerName, ExitCode: &code})
}
