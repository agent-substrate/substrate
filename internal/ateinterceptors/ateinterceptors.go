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

package ateinterceptors

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ServerElapsedTrailer carries the server's handler duration in microseconds,
// so clients can report a latency unaffected by their own scheduling overhead.
const ServerElapsedTrailer = "x-server-elapsed-us"

// NewServerUnaryInterceptor returns a unary interceptor for ateapi. A handler's
// error reaches the caller with the code apierror gives it; any other error,
// including a status received from an upstream service, is Internal.
//
// When includeDebugInfo is true, the full server-side error string is attached
// as a google.rpc.DebugInfo detail whenever it carries more context than the
// client-facing status message.
//
// Request and response bodies are logged as they are: redaction of debug_redact
// fields happens in the shared slog handler (internal/contextlogging) that
// serverboot's InitLogger and InitLoggerWithWriter install as the default logger
// in every server, so it also covers protos logged anywhere else in the process.
func NewServerUnaryInterceptor(includeDebugInfo bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return serverUnaryInterceptor(ctx, req, info, handler, includeDebugInfo)
	}
}

// ServerUnaryInterceptor is NewServerUnaryInterceptor(false).
func ServerUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return serverUnaryInterceptor(ctx, req, info, handler, false)
}

func serverUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler, includeDebugInfo bool) (any, error) {
	startTime := time.Now()

	resp, err := handler(ctx, req)

	elapsed := time.Since(startTime)

	// Observability trailer; failure here must not affect the RPC outcome.
	_ = grpc.SetTrailer(ctx, metadata.Pairs(
		ServerElapsedTrailer,
		strconv.FormatInt(elapsed.Microseconds(), 10),
	))

	pInfo, _ := principal.FromContext(ctx)

	slog.InfoContext(ctx, "Handle RPC",
		slog.String("method", info.FullMethod),
		slog.Any("req", req),
		slog.Any("resp", respForLog(info.FullMethod, resp, err)),
		slog.Any("err", err),
		slog.String("elapsed-time", elapsed.String()),
		slog.Any("principal", pInfo),
	)

	if err != nil {
		if st, ok := apierror.FromError(err); ok {
			if includeDebugInfo && err.Error() != st.Message() {
				withDetails, detailErr := st.WithDetails(&errdetails.DebugInfo{Detail: err.Error()})
				if detailErr != nil {
					slog.WarnContext(ctx, "Failed to attach DebugInfo to gRPC status", slog.Any("err", detailErr))
				} else {
					st = withDetails
				}
			}
			return nil, st.Err()
		}
		return nil, status.Errorf(codes.Internal, "internal server error: %v", err)
	}

	return resp, err
}

// MaxDeadlineUnaryInterceptor returns an interceptor that caps the request context at maxDeadline.
func MaxDeadlineUnaryInterceptor(maxDeadline time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, maxDeadline)
		defer cancel()
		return handler(ctx, req)
	}
}

// InternalServerUnaryInterceptor is for internal services. A handler's error
// reaches the caller with the code apierror gives it; any other error, including
// a status received from an upstream service, is Internal with its full text.
//
// It rejects a request carrying a field this binary does not know, with
// InvalidArgument. Under the version skew policy, an internal service's caller
// sends a field only once the service knows it.
func InternalServerUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	startTime := time.Now()

	resp, err := RejectUnknownFieldsUnaryInterceptor(ctx, req, info, handler)

	slog.InfoContext(ctx, "Handle RPC",
		slog.String("method", info.FullMethod),
		slog.Any("req", req),
		slog.Any("resp", respForLog(info.FullMethod, resp, err)),
		slog.Any("err", err),
		slog.String("elapsed-time", time.Since(startTime).String()),
	)

	if err != nil {
		st, _ := apierror.FromError(err)
		return nil, st.Err()
	}

	return resp, err
}

// respForLog keeps list responses out of the log. A page of a thousand actors
// is tens of kilobytes per call, and at scale those pages rotate the lifecycle
// lines out of the container log. A failed call's response is logged as the
// handler returned it: the generated handlers return a typed nil, which logs
// as null.
func respForLog(method string, resp any, err error) any {
	if err != nil {
		return resp
	}
	name := method[strings.LastIndex(method, "/")+1:]
	if !strings.HasPrefix(name, "List") {
		return resp
	}
	if m, ok := resp.(proto.Message); ok {
		return fmt.Sprintf("<%s response elided, %d bytes>", name, proto.Size(m))
	}
	return resp
}
