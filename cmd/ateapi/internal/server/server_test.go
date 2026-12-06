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
	"errors"
	"path"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apiauthn"
	"google.golang.org/grpc"
)

func TestNew_RequiresPreviewGates(t *testing.T) {
	cfg := Config{
		Authn: apiauthn.ServerConfig{JWTProviders: []apiauthn.JWTProvider{{
			Name:   "test",
			Issuer: "https://issuer.test",
			Verify: func(context.Context, string) (string, error) {
				return "", errors.New("unused")
			},
		}}},
	}
	_, err := New(t.Context(), t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), "PreviewGates") {
		t.Fatalf("New() error = %v, want error naming PreviewGates", err)
	}
}

type callerValueKey struct{}

// The handler of an actor lifecycle RPC keeps running when its caller cancels,
// with the server's own deadline. Its context ends when the server stops.
func TestDetachCallerUnaryInterceptor(t *testing.T) {
	for _, method := range []string{
		ateapi.Control_ResumeActor_FullMethodName,
		ateapi.Control_SuspendActor_FullMethodName,
		ateapi.Control_RevertActor_FullMethodName,
		ateapi.Control_DeleteActor_FullMethodName,
	} {
		t.Run(path.Base(method), func(t *testing.T) {
			stopCtx, stop := context.WithCancel(t.Context())
			srv := &Server{GRPC: grpc.NewServer(), stopDetached: stop}
			caller, cancelCaller := context.WithTimeout(context.WithValue(t.Context(), callerValueKey{}, "kept"), time.Minute)
			defer cancelCaller()

			info := &grpc.UnaryServerInfo{FullMethod: method}
			_, err := detachCallerUnaryInterceptor(stopCtx)(caller, nil, info, func(ctx context.Context, _ any) (any, error) {
				cancelCaller()
				if err := ctx.Err(); err != nil {
					t.Errorf("the handler's context ended with its caller: %v", err)
				}
				if got := ctx.Value(callerValueKey{}); got != "kept" {
					t.Errorf("the handler's context lost the caller's values: got %v", got)
				}
				deadline, ok := ctx.Deadline()
				if left := time.Until(deadline); !ok || left > maxRPCDeadline || left < maxRPCDeadline-time.Minute {
					t.Errorf("deadline = %v (set %v), want about %v from now", deadline, ok, maxRPCDeadline)
				}

				srv.Stop()
				select {
				case <-ctx.Done():
				case <-time.After(10 * time.Second):
					t.Error("the handler's context is still alive after Stop")
				}
				return nil, ctx.Err()
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("handler error after Stop = %v, want context.Canceled", err)
			}
		})
	}
}

// Any other RPC ends with its caller. CreateTag stands for them: it copies a
// snapshot under two leases.
func TestDetachCallerUnaryInterceptor_OtherMethod(t *testing.T) {
	caller, cancelCaller := context.WithCancel(t.Context())
	defer cancelCaller()

	info := &grpc.UnaryServerInfo{FullMethod: ateapi.Control_CreateTag_FullMethodName}
	_, err := detachCallerUnaryInterceptor(t.Context())(caller, nil, info, func(ctx context.Context, _ any) (any, error) {
		cancelCaller()
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("handler error after its caller cancelled = %v, want context.Canceled", err)
	}
}
