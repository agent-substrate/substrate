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

package harness

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/durationpb"

	hookv1 "go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/actorhook"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness/grpcfake"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
)

// HookMethod is the gRPC full name of an APIActorHook RPC ate-api invokes,
// which a fault can be injected into.
type HookMethod string

const (
	HookOnCreateActor = HookMethod(hookv1.APIActorHook_OnCreateActor_FullMethodName)
	HookOnUpdateActor = HookMethod(hookv1.APIActorHook_OnUpdateActor_FullMethodName)
	HookOnDeleteActor = HookMethod(hookv1.APIActorHook_OnDeleteActor_FullMethodName)
)

const hookServerDNSName = "hook.harness.local"

// ActorHookOption configures a harness's opt-in API actor hook.
type ActorHookOption func(*actorHookSpec)

type actorHookSpec struct {
	timeout             time.Duration
	includeGoldenActors bool
	spiffeID            string
}

// WithHookTimeout overrides the per-RPC API actor hook timeout.
func WithHookTimeout(d time.Duration) ActorHookOption {
	return func(s *actorHookSpec) {
		s.timeout = d
	}
}

// WithIncludeGoldenActors configures whether golden actors trigger hooks.
func WithIncludeGoldenActors(include bool) ActorHookOption {
	return func(s *actorHookSpec) {
		s.includeGoldenActors = include
	}
}

// WithHookSPIFFEID configures the fake hook server's certificate with a
// spiffe:// URI SAN and sets tls.server_name to that SPIFFE ID.
func WithHookSPIFFEID(spiffeID string) ActorHookOption {
	return func(s *actorHookSpec) {
		s.spiffeID = spiffeID
	}
}

// WithActorHooks enables ate-api's opt-in API actor hooks backed by
// a real TLS 1.3 mTLS fake hook server over a TCP listener. Callers must also
// pass WithPreviewServer(preview.GateAPIActorHooks).
func WithActorHooks(opts ...ActorHookOption) Option {
	return func(h *Harness) {
		spec := &actorHookSpec{}
		for _, opt := range opts {
			opt(spec)
		}
		h.hookSpec = spec
	}
}

type hookDecision struct {
	decision hookv1.Decision
	message  string
}

// ActorHooks is an in-process TLS 1.3 mTLS fake implementing
// hookv1.APIActorHookServer.
type ActorHooks struct {
	hookv1.UnimplementedAPIActorHookServer

	fake *grpcfake.Service[HookMethod]

	mu       sync.Mutex
	defaults map[HookMethod]hookDecision
	queued   map[HookMethod][]hookDecision
}

func newActorHooks() *ActorHooks {
	return &ActorHooks{
		fake: grpcfake.NewService(HookOnCreateActor, HookOnUpdateActor, HookOnDeleteActor),
		defaults: map[HookMethod]hookDecision{
			HookOnCreateActor: {decision: hookv1.Decision_DECISION_ALLOW},
			HookOnUpdateActor: {decision: hookv1.Decision_DECISION_ALLOW},
		},
		queued: map[HookMethod][]hookDecision{},
	}
}

// On returns the Fault deciding how calls to method behave.
func (l *ActorHooks) On(method HookMethod) *grpcfake.Fault {
	return l.fake.On(method)
}

// RecordCalls starts recording APIActorHook calls from ate-api from now on.
func (l *ActorHooks) RecordCalls() *grpcfake.Recording[HookMethod] {
	return l.fake.Record()
}

// SetDefaultDecision sets the default Decision returned by method when no queued response exists.
func (l *ActorHooks) SetDefaultDecision(method HookMethod, decision hookv1.Decision, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.defaults[method] = hookDecision{decision: decision, message: message}
}

// QueueDecision queues a one-shot Decision response for method.
func (l *ActorHooks) QueueDecision(method HookMethod, decision hookv1.Decision, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.queued[method] = append(l.queued[method], hookDecision{decision: decision, message: message})
}

func (l *ActorHooks) nextDecision(method HookMethod) hookDecision {
	l.mu.Lock()
	defer l.mu.Unlock()
	if q := l.queued[method]; len(q) > 0 {
		next := q[0]
		l.queued[method] = q[1:]
		return next
	}
	return l.defaults[method]
}

// OnCreateActor implements hookv1.APIActorHookServer.
func (l *ActorHooks) OnCreateActor(context.Context, *hookv1.OnCreateActorRequest) (*hookv1.OnCreateActorResponse, error) {
	resp := l.nextDecision(HookOnCreateActor)
	return &hookv1.OnCreateActorResponse{Decision: resp.decision, StatusMessage: resp.message}, nil
}

// OnUpdateActor implements hookv1.APIActorHookServer.
func (l *ActorHooks) OnUpdateActor(context.Context, *hookv1.OnUpdateActorRequest) (*hookv1.OnUpdateActorResponse, error) {
	resp := l.nextDecision(HookOnUpdateActor)
	return &hookv1.OnUpdateActorResponse{Decision: resp.decision, StatusMessage: resp.message}, nil
}

// OnDeleteActor implements hookv1.APIActorHookServer.
func (l *ActorHooks) OnDeleteActor(context.Context, *hookv1.OnDeleteActorRequest) (*hookv1.OnDeleteActorResponse, error) {
	return &hookv1.OnDeleteActorResponse{}, nil
}

func (h *Harness) startActorHooks() *actorhook.Client {
	h.t.Helper()

	var serverCert tls.Certificate
	var serverName string
	var err error
	if h.hookSpec.spiffeID != "" {
		serverName = h.hookSpec.spiffeID
		uri, parseErr := url.Parse(serverName)
		if parseErr != nil {
			h.t.Fatalf("parsing hook SPIFFE ID %q: %v", serverName, parseErr)
		}
		serverCert, err = h.pki.issue(&x509.Certificate{
			Subject:     pkix.Name{CommonName: uri.Path},
			URIs:        []*url.URL{uri},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
	} else {
		serverName = hookServerDNSName
		serverCert, err = h.pki.servingCert(serverName)
	}
	if err != nil {
		h.t.Fatalf("issuing hook serving cert: %v", err)
	}

	serverTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    h.pki.pool,
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		h.t.Fatalf("listening for fake actor hook: %v", err)
	}
	srv := h.ActorHooks.fake.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	hookv1.RegisterAPIActorHookServer(srv, h.ActorHooks)
	go func() { _ = srv.Serve(lis) }()
	h.t.Cleanup(srv.Stop)

	dir := h.t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	anchors, err := h.pki.ca.TrustAnchors()
	if err != nil {
		h.t.Fatalf("reading hook CA anchors: %v", err)
	}
	var caBuf bytes.Buffer
	for _, a := range anchors {
		if err := pem.Encode(&caBuf, &pem.Block{Type: "CERTIFICATE", Bytes: a.Raw}); err != nil {
			h.t.Fatalf("encoding hook CA anchor: %v", err)
		}
	}
	if err := os.WriteFile(caPath, caBuf.Bytes(), 0o600); err != nil {
		h.t.Fatalf("writing hook CA bundle: %v", err)
	}

	clientCert, err := h.pki.clientCert("spiffe://" + clientTrustDomain + "/ate-api-server")
	if err != nil {
		h.t.Fatalf("issuing hook client cert: %v", err)
	}
	clientCredPath, err := writeCredBundle(filepath.Join(dir, "client.pem"), clientCert)
	if err != nil {
		h.t.Fatalf("writing hook client credential bundle: %v", err)
	}

	target := &ateconfigpb.APIActorHookTarget{
		Name:                "harness-hook",
		Endpoint:            "tcp://" + lis.Addr().String(),
		IncludeGoldenActors: h.hookSpec.includeGoldenActors,
		Tls: &ateconfigpb.APIActorHookTLSConfig{
			CaBundleFile:         caPath,
			ClientCredBundleFile: clientCredPath,
			ServerName:           serverName,
		},
	}
	if h.hookSpec.timeout > 0 {
		target.Timeout = durationpb.New(h.hookSpec.timeout)
	}

	client, err := actorhook.NewClient(&ateconfigpb.APIActorHooksConfig{
		Hooks: []*ateconfigpb.APIActorHookTarget{target},
	})
	if err != nil {
		h.t.Fatalf("creating actor hook client: %v", err)
	}
	h.t.Cleanup(func() { _ = client.Close() })
	return client
}

func writeCredBundle(path string, cert tls.Certificate) (string, error) {
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		return "", fmt.Errorf("marshaling PKCS#8 key: %w", err)
	}
	var buf bytes.Buffer
	if err := pem.Encode(&buf, &pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}); err != nil {
		return "", fmt.Errorf("encoding private key PEM: %w", err)
	}
	for _, raw := range cert.Certificate {
		if err := pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: raw}); err != nil {
			return "", fmt.Errorf("encoding certificate PEM: %w", err)
		}
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		return "", fmt.Errorf("writing credential bundle: %w", err)
	}
	return path, nil
}
