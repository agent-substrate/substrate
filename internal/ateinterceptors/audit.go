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
	"log/slog"
	"time"

	"go.ate.dev/substrate/internal/principal"
	"google.golang.org/grpc"
)

// ResourceResolver returns the resource identifier a request targets, for the
// resource field of an audit line. The ateapi authorization registry supplies
// one; it returns "" when the method has no rule or the request names no
// resource.
type ResourceResolver func(fullMethod string, req any) string

// RPCAudit is the outermost interceptor in the ateapi server chain. It runs
// before authentication and authorization, so a rejected call is logged the
// same way an allowed one is: decision is denied and principal is empty for a
// caller that failed auth. It carries no request on the stream path, since a
// stream has no single request message. Redaction of debug_redact fields
// happens in the shared slog handler, as for the other interceptors.
func RPCAudit(resolve ResourceResolver) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logRPC(ctx, info.FullMethod, req, respForLog(info.FullMethod, resp, err), err, time.Since(start), resolve)
		return resp, err
	}
}

// RPCAuditStream is the outermost interceptor in the ateapi stream chain. It
// mirrors RPCAudit for streaming RPCs: it logs one line per stream after the
// stream ends, whether it ended in an error or not, so a rejected stream is
// auditable too.
func RPCAuditStream(resolve ResourceResolver) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		logRPC(ctxFromStream(ss), info.FullMethod, nil, nil, err, time.Since(start), resolve)
		return err
	}
}

// ctxFromStream returns the stream's context, which the outer authentication
// interceptor has already replaced with the one carrying the principal.
func ctxFromStream(ss grpc.ServerStream) context.Context {
	if ss == nil {
		return context.Background()
	}
	return ss.Context()
}

// logRPC writes one audit line per call.
func logRPC(ctx context.Context, method string, req, resp any, err error, elapsed time.Duration, resolve ResourceResolver) {
	decision := "allowed"
	if err != nil {
		decision = "denied"
	}
	resource := ""
	if resolve != nil {
		resource = resolve(method, req)
	}
	pInfo, _ := principal.FromContext(ctx)
	slog.InfoContext(ctx, "RPC",
		slog.String("method", method),
		slog.String("decision", decision),
		slog.String("resource", resource),
		slog.Any("req", req),
		slog.Any("resp", resp),
		slog.Any("err", err),
		slog.String("elapsed-time", elapsed.String()),
		slog.String("principal_id", pInfo.ID),
		slog.String("principal_kind", pInfo.Kind),
		slog.String("principal_issuer", pInfo.Issuer),
	)
}
