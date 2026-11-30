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

//go:build envoy_integration

package envoy_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"text/template"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"

	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/proto/grpcechopb"
)

const (
	staleAssignmentHeader = "x-ate-assignment-stale"
	replayGuardHeader     = "x-ate-ingress-cache-replay"

	// extProcCalls keys the mock ext_proc call count in proxy.stats.
	extProcCalls = "ext_proc_calls"
)

// The filter has a single atunnel_port, so the workers share one port and each
// listens on its own loopback address.
var workerIPs = []string{"127.0.0.11", "127.0.0.12", "127.0.0.13"}

var httpClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Timeout:       5 * time.Second,
}

// envoyDockerRequired reports whether the test fails without Docker. Otherwise
// it skips.
func envoyDockerRequired() bool {
	return os.Getenv("CI") == "true" || os.Getenv("REQUIRE_DOCKER") == "true"
}

func requireDocker(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skipf("skipping Envoy integration test on %s: requires Linux --network=host and loopback aliases %v", runtime.GOOS, workerIPs)
	}
	out, err := exec.CommandContext(t.Context(), "docker", "info", "--format", "{{.ServerVersion}}").CombinedOutput()
	if err == nil {
		return
	}
	if envoyDockerRequired() {
		t.Fatalf("docker is required in CI/REQUIRE_DOCKER mode: %v: %s", err, bytes.TrimSpace(out))
	}
	t.Skipf("skipping Envoy integration test: docker unavailable: %v", err)
}

// resolveEnvoyImage returns ENVOY_DATAPLANE_IMAGE if set. Otherwise it builds
// the Dockerfile in this directory into a tag that it removes after the test.
func resolveEnvoyImage(t *testing.T) string {
	t.Helper()
	if img := strings.TrimSpace(os.Getenv("ENVOY_DATAPLANE_IMAGE")); img != "" {
		return img
	}
	tag := fmt.Sprintf("substrate-envoy-integration-%d-%d:test", os.Getpid(), time.Now().UnixNano())
	if out, err := exec.CommandContext(t.Context(), "docker", "build", "-t", tag, ".").CombinedOutput(); err != nil {
		t.Fatalf("docker build cmd/dataplane/envoy: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "docker", "rmi", "-f", tag).Run()
	})
	return tag
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	defer func() { _ = lis.Close() }()
	return lis.Addr().(*net.TCPAddr).Port
}

// mockWorker simulates atunnel in front of an actor that serves HTTP/1.1 and
// h2c gRPC. A connect worker accepts CONNECT tunnels to the actor, as atunnel
// does with --upstream-connect=true. Otherwise it serves the actor's requests
// itself.
type mockWorker struct {
	grpcechopb.UnimplementedEchoServer
	ip      string
	port    int
	connect bool
	grpcSrv *grpc.Server
	srvs    []*http.Server

	mu         sync.Mutex
	active     map[string]bool
	tunnels    map[string][]context.CancelFunc
	execCounts map[string]int
	block      *echoBlock

	reqCount, leakedReplayHdr, leakedActorHdr atomic.Int64
}

// echoBlock makes Echo(msg) close reached and then wait for release.
type echoBlock struct {
	msg              string
	once             sync.Once
	reached, release chan struct{}
}

func (w *mockWorker) Echo(ctx context.Context, req *grpcechopb.EchoRequest) (*grpcechopb.EchoResponse, error) {
	msg := req.GetMessage()
	w.mu.Lock()
	w.execCounts[msg]++
	b := w.block
	w.mu.Unlock()
	if b != nil && b.msg == msg {
		b.once.Do(func() { close(b.reached) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.release:
		}
	}
	return &grpcechopb.EchoResponse{Message: msg}, nil
}

func (*mockWorker) EchoStream(req *grpcechopb.EchoStreamRequest, stream grpcechopb.Echo_EchoStreamServer) error {
	for i := range req.GetCount() {
		if err := stream.Send(&grpcechopb.EchoResponse{Message: req.GetMessage(), Index: i}); err != nil {
			return err
		}
	}
	return nil
}

func (*mockWorker) EchoBidi(stream grpcechopb.Echo_EchoBidiServer) error {
	for i := int32(0); ; i++ {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&grpcechopb.EchoResponse{Message: req.GetMessage(), Index: i}); err != nil {
			return err
		}
	}
}

func startMockWorker(ip string, port int, connect bool) (*mockWorker, error) {
	w := &mockWorker{
		ip:         ip,
		connect:    connect,
		grpcSrv:    grpc.NewServer(),
		active:     make(map[string]bool),
		tunnels:    make(map[string][]context.CancelFunc),
		execCounts: make(map[string]int),
	}
	grpcechopb.RegisterEchoServer(w.grpcSrv, w)
	front := http.HandlerFunc(w.serveActor)
	if connect {
		backend, err := w.listen("127.0.0.1:0", front)
		if err != nil {
			return nil, err
		}
		front = w.serveConnect(backend.String())
	}
	addr, err := w.listen(net.JoinHostPort(ip, strconv.Itoa(port)), front)
	if err != nil {
		w.Stop()
		return nil, err
	}
	w.port = addr.Port
	return w, nil
}

// listen serves h over HTTP/1.1 and h2c on addr.
func (w *mockWorker) listen(addr string, h http.Handler) (*net.TCPAddr, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{Handler: h, Protocols: protocols, ReadHeaderTimeout: 10 * time.Second}
	w.srvs = append(w.srvs, srv)
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().(*net.TCPAddr), nil
}

// serveActor is the actor. Without CONNECT it is also atunnel, which answers
// 421 for an actor that is not active on this worker.
func (w *mockWorker) serveActor(rw http.ResponseWriter, r *http.Request) {
	if r.Header.Get(replayGuardHeader) != "" {
		w.leakedReplayHdr.Add(1)
	}
	actor := r.Header.Get(atenet.TargetActorHeader)
	switch {
	case w.connect:
		if actor != "" {
			w.leakedActorHdr.Add(1)
		}
	case !w.isActive(actor):
		misdirected(rw)
		return
	default:
		w.reqCount.Add(1)
	}
	if r.ProtoMajor == 2 && strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/grpc") {
		w.grpcSrv.ServeHTTP(rw, r)
		return
	}
	body, _ := io.ReadAll(r.Body)
	switch r.URL.Path {
	case "/echo":
		rw.Header().Set("X-Seen-Trailer", r.Trailer.Get("X-Client-Trailer"))
		_, _ = rw.Write(body)
	case "/redirect302":
		rw.Header().Set("Location", "https://example.com/after-post")
		rw.WriteHeader(http.StatusFound)
	default:
		http.NotFound(rw, r)
	}
}

// serveConnect tunnels each CONNECT for an active actor to backend.
func (w *mockWorker) serveConnect(backend string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(rw, "CONNECT required", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		actor := r.Header.Get(atenet.TargetActorHeader)
		w.mu.Lock()
		ok := w.active[actor]
		if ok {
			w.tunnels[actor] = append(w.tunnels[actor], cancel)
		}
		w.mu.Unlock()
		if !ok {
			misdirected(rw)
			return
		}

		var d net.Dialer
		upstream, err := d.DialContext(ctx, "tcp", backend)
		if err != nil {
			http.Error(rw, "bad gateway", http.StatusBadGateway)
			return
		}
		context.AfterFunc(ctx, func() { _ = upstream.Close() })
		rw.WriteHeader(http.StatusOK)
		if err := http.NewResponseController(rw).Flush(); err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(upstream, r.Body)
			if tc, ok := upstream.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			}
		}()
		_, _ = io.Copy(flushingWriter{rw}, upstream)
	}
}

func misdirected(rw http.ResponseWriter) {
	rw.Header().Set(staleAssignmentHeader, "true")
	http.Error(rw, "misdirected request", http.StatusMisdirectedRequest)
}

type flushingWriter struct{ http.ResponseWriter }

func (f flushingWriter) Write(p []byte) (int, error) {
	n, err := f.ResponseWriter.Write(p)
	if n > 0 {
		_ = http.NewResponseController(f.ResponseWriter).Flush()
	}
	return n, err
}

func (w *mockWorker) isActive(actor string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active[actor]
}

func (w *mockWorker) Activate(actor string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.active[actor] = true
}

// RejectNew makes the worker answer 421 to new requests and CONNECTs for
// actor. Open tunnels stay up.
func (w *mockWorker) RejectNew(actor string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.active, actor)
}

// Deactivate is RejectNew and also closes the actor's tunnels.
func (w *mockWorker) Deactivate(actor string) {
	w.mu.Lock()
	delete(w.active, actor)
	cancels := w.tunnels[actor]
	delete(w.tunnels, actor)
	w.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

// BlockOn makes Echo(msg) close reached and then wait for release.
func (w *mockWorker) BlockOn(msg string) (reached <-chan struct{}, release func()) {
	b := &echoBlock{msg: msg, reached: make(chan struct{}), release: make(chan struct{})}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.block = b
	return b.reached, sync.OnceFunc(func() { close(b.release) })
}

func (w *mockWorker) ExecCount(msg string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.execCounts[msg]
}

// Stop closes the listeners and every open connection.
func (w *mockWorker) Stop() {
	for _, srv := range w.srvs {
		_ = srv.Close()
	}
}

// startWorkers starts one mock worker per address in ips, all on one port.
func startWorkers(t *testing.T, connect bool, ips ...string) []*mockWorker {
	t.Helper()
	var err error
	for range 5 {
		var ws []*mockWorker
		port := 0
		for _, ip := range ips {
			var w *mockWorker
			if w, err = startMockWorker(ip, port, connect); err != nil {
				break
			}
			ws, port = append(ws, w), w.port
		}
		stop := func() {
			for _, w := range ws {
				w.Stop()
			}
		}
		if err == nil {
			t.Cleanup(stop)
			return ws
		}
		stop()
	}
	t.Fatalf("bind %d mock workers on a shared port: %v", len(ips), err)
	return nil
}

// mockExtProc routes each request to the worker that Place last named for its
// actor.
type mockExtProc struct {
	extprocv3.UnimplementedExternalProcessorServer
	port, workerPort int
	calls            atomic.Int64

	mu         sync.Mutex
	placements map[string]string // actor -> worker IP
}

func startMockExtProc(t *testing.T, workerPort int) *mockExtProc {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock ext_proc: %v", err)
	}
	e := &mockExtProc{
		port:       lis.Addr().(*net.TCPAddr).Port,
		workerPort: workerPort,
		placements: make(map[string]string),
	}
	srv := grpc.NewServer()
	extprocv3.RegisterExternalProcessorServer(srv, e)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return e
}

// Place activates actor on w and routes it there.
func (e *mockExtProc) Place(actor string, w *mockWorker) {
	w.Activate(actor)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.placements[actor] = w.ip
}

func (e *mockExtProc) Process(stream extprocv3.ExternalProcessor_ProcessServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		rh := req.GetRequestHeaders()
		if rh == nil {
			continue
		}
		e.calls.Add(1)

		var actor string
		for _, h := range rh.GetHeaders().GetHeaders() {
			if strings.EqualFold(h.GetKey(), atenet.TargetActorHeader) {
				actor = cmp.Or(string(h.GetRawValue()), h.GetValue())
			}
		}
		e.mu.Lock()
		workerIP, ok := e.placements[actor]
		e.mu.Unlock()
		if !ok {
			return fmt.Errorf("no placement for actor %q", actor)
		}

		md, err := structpb.NewStruct(map[string]any{
			"envoy.filters.listener.original_dst": map[string]any{
				"local": net.JoinHostPort(workerIP, strconv.Itoa(e.workerPort)),
				"port":  "80",
			},
		})
		if err != nil {
			return err
		}
		setActor := &corev3.HeaderValueOption{
			Header:       &corev3.HeaderValue{Key: atenet.TargetActorHeader, RawValue: []byte(actor)},
			AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
		}
		if err := stream.Send(&extprocv3.ProcessingResponse{
			Response: &extprocv3.ProcessingResponse_RequestHeaders{
				RequestHeaders: &extprocv3.HeadersResponse{
					Response: &extprocv3.CommonResponse{
						HeaderMutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{setActor}},
					},
				},
			},
			DynamicMetadata: md,
		}); err != nil {
			return err
		}
	}
}

// envoyBootstrap is the Envoy config that startProxy renders. Each upstream
// has a route for cache hits, which skips ext_proc, and then a route for the
// rest. With .Connect it has the topology that xds.go builds for
// --upstream-connect=true: the actor_tunnel clusters feed the actor_connect
// internal listener, where tunnel_watcher and tcp_proxy tunnel each request to
// atunnel over CONNECT.
var envoyBootstrap = template.Must(template.New("envoy.yaml").Parse(`admin:
  address: { socket_address: { address: 127.0.0.1, port_value: {{.AdminPort}} } }
{{- if .Connect}}
bootstrap_extensions:
- name: envoy.bootstrap.internal_listener
  typed_config: { "@type": type.googleapis.com/envoy.extensions.bootstrap.internal_listener.v3.InternalListener }
{{- end}}
static_resources:
  listeners:
  - name: ingress_listener
    address: { socket_address: { address: 127.0.0.1, port_value: {{.ProxyPort}} } }
    filter_chains:
    - filters:
      - name: envoy.filters.network.http_connection_manager
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          stat_prefix: ingress_http
          codec_type: AUTO
          http_protocol_options: { enable_trailers: {{not .Connect}} }
          http2_protocol_options: { max_concurrent_streams: 1024 }
          route_config:
            name: substrate_routes
            virtual_hosts:
            - name: local_service
              domains: ["*"]
              routes:
{{- range $u := .Upstreams}}{{range $hit := $.HitThenMiss}}
              - match:
                  prefix: "/"
{{- if $u.GRPC}}
                  headers:
                  - { name: ":method", string_match: { exact: "POST" } }
                  - { name: "content-type", string_match: { safe_regex: { regex: "(?i)^application/grpc([+;].*)?$" } } }
{{- end}}
{{- if $hit}}
                  dynamic_metadata: [{ filter: ate.ingress_cache, path: [{ key: hit }], value: { string_match: { exact: "true" } } }]
                typed_per_filter_config:
                  envoy.filters.http.ext_proc: { "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute, disabled: true }
{{- end}}
                request_headers_to_remove: [{{if $.Connect}}"ate-target-actor", {{end}}"x-ate-ingress-cache-replay"]
{{- if and $hit $.MaxBodyBytes}}
                request_body_buffer_limit: {{$.MaxBodyBytes}}
                route: { cluster: {{$u.Cluster}}, timeout: 30s, internal_redirect_policy: { max_internal_redirects: 0 } }
{{- else}}
                route: { cluster: {{$u.Cluster}}, timeout: 30s }
{{- end}}
{{- end}}{{end}}
          http_filters:
          - name: envoy.filters.http.dynamic_modules
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.dynamic_modules.v3.DynamicModuleFilter
              dynamic_module_config: { name: envoy_substrate_ingress_cache }
              filter_name: envoy_substrate_ingress_cache
              filter_config:
                "@type": type.googleapis.com/google.protobuf.StringValue
                value: {{printf "%q" .FilterConfig}}
          - name: envoy.filters.http.ext_proc
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor
              grpc_service: { envoy_grpc: { cluster_name: ext_proc_cluster }, timeout: 5s }
              mutation_rules: { allow_all_routing: true }
              message_timeout: 5s
              processing_mode: { request_header_mode: SEND, response_header_mode: SKIP, request_body_mode: NONE, response_body_mode: NONE, request_trailer_mode: SKIP, response_trailer_mode: SKIP }
              metadata_options:
                forwarding_namespaces: { untyped: ["envoy.filters.listener.original_dst"] }
                receiving_namespaces: { untyped: ["envoy.filters.listener.original_dst"] }
{{- if .Connect}}
          - name: envoy.filters.http.set_filter_state
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.set_filter_state.v3.Config
              on_request_headers:
              - object_key: dev.ate.tunnel.key
                factory_key: envoy.hashable_string
                shared_with_upstream: ONCE
                format_string: { text_format_source: { inline_string: "%DYNAMIC_METADATA(envoy.filters.listener.original_dst:local)%|%REQ(ate-target-actor)%|%DYNAMIC_METADATA(envoy.filters.listener.original_dst:port)%" } }
              - object_key: dev.ate.tunnel.worker
                factory_key: envoy.string
                shared_with_upstream: ONCE
                format_string: { text_format_source: { inline_string: "%DYNAMIC_METADATA(envoy.filters.listener.original_dst:local)%" } }
              - object_key: dev.ate.tunnel.actor
                factory_key: envoy.string
                shared_with_upstream: ONCE
                format_string: { text_format_source: { inline_string: "%REQ(ate-target-actor)%" } }
              - object_key: dev.ate.tunnel.port
                factory_key: envoy.string
                shared_with_upstream: ONCE
                format_string: { text_format_source: { inline_string: "%DYNAMIC_METADATA(envoy.filters.listener.original_dst:port)%" } }
{{- end}}
          - name: envoy.filters.http.router
            typed_config: { "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router }
{{- if .Connect}}
  - name: actor_connect
    internal_listener: {}
    filter_chains:
    - filters:
      - name: envoy.filters.network.set_filter_state
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.set_filter_state.v3.Config
          on_new_connection:
          - object_key: envoy.network.transport_socket.original_dst_address
            format_string: { text_format_source: { inline_string: "%FILTER_STATE(dev.ate.tunnel.worker:PLAIN)%" } }
      - name: envoy.filters.network.dynamic_modules
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.dynamic_modules.v3.DynamicModuleNetworkFilter
          dynamic_module_config: { name: envoy_substrate_ingress_cache }
          filter_name: tunnel_watcher
      - name: envoy.filters.network.tcp_proxy
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.tcp_proxy.v3.TcpProxy
          stat_prefix: actor_connect
          cluster: actor_connect
          idle_timeout: 0s
          tunneling_config:
            hostname: "actor:%FILTER_STATE(dev.ate.tunnel.port:PLAIN)%"
            headers_to_add:
            - header: { key: ate-target-actor, value: "%FILTER_STATE(dev.ate.tunnel.actor:PLAIN)%" }
              append_action: OVERWRITE_IF_EXISTS_OR_ADD
            propagate_response_headers: true
{{- end}}
  clusters:
  - name: ext_proc_cluster
    type: STATIC
    connect_timeout: 1s
    typed_extension_protocol_options:
      envoy.extensions.upstreams.http.v3.HttpProtocolOptions:
        "@type": type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions
        explicit_http_config: { http2_protocol_options: {} }
    load_assignment:
      cluster_name: ext_proc_cluster
      endpoints: [{ lb_endpoints: [{ endpoint: { address: { socket_address: { address: 127.0.0.1, port_value: {{.ExtProcPort}} } } } }] }]
{{- range .Upstreams}}
  - name: {{.Cluster}}
    connect_timeout: 1s
{{- if $.Connect}}
    type: STATIC
    transport_socket:
      name: internal_upstream
      typed_config:
        "@type": type.googleapis.com/envoy.extensions.transport_sockets.internal_upstream.v3.InternalUpstreamTransport
        transport_socket:
          name: envoy.transport_sockets.raw_buffer
          typed_config: { "@type": type.googleapis.com/envoy.extensions.transport_sockets.raw_buffer.v3.RawBuffer }
    load_assignment:
      cluster_name: {{.Cluster}}
      endpoints: [{ lb_endpoints: [{ endpoint: { address: { envoy_internal_address: { server_listener_name: actor_connect } } } }] }]
{{- else}}
    type: ORIGINAL_DST
    lb_policy: CLUSTER_PROVIDED
    original_dst_lb_config: { metadata_key: { key: envoy.filters.listener.original_dst, path: [{ key: local }] } }
{{- end}}
    typed_extension_protocol_options:
      envoy.extensions.upstreams.http.v3.HttpProtocolOptions:
        "@type": type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions
{{- if .GRPC}}
        explicit_http_config: { http2_protocol_options: {} }
{{- else}}
        explicit_http_config: { http_protocol_options: { enable_trailers: {{not $.Connect}} } }
{{- end}}
{{- end}}
{{- if .Connect}}
  - name: actor_connect
    type: ORIGINAL_DST
    connect_timeout: 1s
    lb_policy: CLUSTER_PROVIDED
    original_dst_lb_config: { upstream_port_override: {{.WorkerPort}} }
    typed_extension_protocol_options:
      envoy.extensions.upstreams.http.v3.HttpProtocolOptions:
        "@type": type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions
        explicit_http_config: { http2_protocol_options: {} }
{{- end}}
`))

// proxy is an Envoy container with clients for its listener and admin port.
type proxy struct {
	url, adminURL string
	extProc       *mockExtProc
	client        grpcechopb.EchoClient
}

// startProxy runs Envoy with the ingress-cache filter in front of extProc and
// its workers. With connect it reaches the workers over CONNECT tunnels.
func startProxy(t *testing.T, image string, extProc *mockExtProc, maxBodyBytes, timeoutMs int, connect bool) *proxy {
	t.Helper()
	filterCfg, err := json.Marshal(map[string]any{
		"cache_ttl_seconds":      30,
		"atunnel_port":           extProc.workerPort,
		"max_cached_actors":      10000,
		"max_cached_body_bytes":  maxBodyBytes,
		"body_buffer_timeout_ms": timeoutMs,
	})
	if err != nil {
		t.Fatalf("marshal filter config: %v", err)
	}
	type upstream struct {
		Cluster string
		GRPC    bool
	}
	upstreams := []upstream{{"actor_original_dst_h2", true}, {"actor_original_dst_h1", false}}
	if connect {
		upstreams = []upstream{{"actor_tunnel_http2", true}, {"actor_tunnel_http1", false}}
	}
	adminPort, proxyPort := allocFreePort(t), allocFreePort(t)
	var cfg bytes.Buffer
	if err := envoyBootstrap.Execute(&cfg, map[string]any{
		"AdminPort":    adminPort,
		"ProxyPort":    proxyPort,
		"ExtProcPort":  extProc.port,
		"WorkerPort":   extProc.workerPort,
		"MaxBodyBytes": maxBodyBytes,
		"FilterConfig": string(filterCfg),
		"Connect":      connect,
		"Upstreams":    upstreams,
		"HitThenMiss":  []bool{true, false},
	}); err != nil {
		t.Fatalf("render envoy config: %v", err)
	}

	// Without --rm, `docker logs` can still report why Envoy exited early.
	name := fmt.Sprintf("substrate-envoy-ic-%d-%d", os.Getpid(), time.Now().UnixNano())
	if out, err := exec.CommandContext(t.Context(), "docker", "run", "-d", "--name", name, "--network=host", image,
		"--config-yaml", cfg.String(), "--disable-hot-restart", "--concurrency", "1", "--log-level", "warn",
	).CombinedOutput(); err != nil {
		t.Fatalf("docker run envoy: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "docker", "rm", "-f", name).Run()
	})

	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(proxyPort))
	p := &proxy{url: "http://" + addr, adminURL: fmt.Sprintf("http://127.0.0.1:%d", adminPort), extProc: extProc}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		r := send(newRequest(t, http.MethodGet, p.adminURL+"/ready", "", nil))
		if r.err == nil && r.StatusCode == http.StatusOK && strings.TrimSpace(r.body) == "LIVE" {
			break
		}
		if time.Now().After(deadline) {
			logs, _ := exec.CommandContext(t.Context(), "docker", "logs", name).CombinedOutput()
			t.Fatalf("envoy container %s did not become ready; logs:\n%s", name, logs)
		}
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	p.client = grpcechopb.NewEchoClient(conn)
	return p
}

// response is an HTTP response with its body read.
type response struct {
	*http.Response
	body string
	err  error
}

// newRequest builds a request that carries actor in ate-target-actor.
func newRequest(t *testing.T, method, url, actor string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if actor != "" {
		req.Header.Set(atenet.TargetActorHeader, actor)
	}
	return req
}

func send(req *http.Request) response {
	resp, err := httpClient.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return response{resp, string(body), err}
}

func sendAsync(req *http.Request) <-chan response {
	ch := make(chan response, 1)
	go func() { ch <- send(req) }()
	return ch
}

// do sends an HTTP/1.1 request for actor through the proxy.
func (p *proxy) do(t *testing.T, method, path, actor string, body io.Reader) response {
	t.Helper()
	return send(newRequest(t, method, p.url+path, actor, body))
}

func (r response) want(t *testing.T, status int, body string) {
	t.Helper()
	if r.err != nil {
		t.Fatalf("request failed: %v", r.err)
	}
	if r.StatusCode != status || r.body != body {
		t.Fatalf("got status %d with %d-byte body %.60q, want %d with %d-byte body %.60q", r.StatusCode, len(r.body), r.body, status, len(body), body)
	}
}

// chunked hides the length of s so that the client sends it chunked.
func chunked(s string) io.Reader {
	return struct{ io.Reader }{strings.NewReader(s)}
}

// actorCtx returns a context for one gRPC call to actor. kv adds metadata.
func actorCtx(t *testing.T, actor string, kv ...string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, append([]string{atenet.TargetActorHeader, actor}, kv...)...)
}

// echo calls Echo for actor and requires the reply to carry msg.
func (p *proxy) echo(t *testing.T, actor, msg string, kv ...string) {
	t.Helper()
	resp, err := p.client.Echo(actorCtx(t, actor, kv...), &grpcechopb.EchoRequest{Message: msg})
	if err != nil || resp.GetMessage() != msg {
		t.Fatalf("Echo(%.60q) for %s: got %d-byte message, err=%v", msg, actor, len(resp.GetMessage()), err)
	}
}

// stats returns the Envoy stats whose names match filter, plus extProcCalls.
// The ate_ingress_cache stats are keyed by the name after that prefix.
func (p *proxy) stats(t *testing.T, filter string) map[string]int64 {
	t.Helper()
	r := send(newRequest(t, http.MethodGet, p.adminURL+"/stats?filter="+filter, "", nil))
	if r.err != nil || r.StatusCode != http.StatusOK {
		t.Fatalf("fetch envoy stats: %v", cmp.Or(r.err, fmt.Errorf("status %d", r.StatusCode)))
	}
	out := map[string]int64{extProcCalls: p.extProc.calls.Load()}
	for line := range strings.SplitSeq(r.body, "\n") {
		k, v, _ := strings.Cut(line, ": ")
		if _, name, ok := strings.Cut(k, "ate_ingress_cache."); ok {
			k = name
		}
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			out[k] = n
		}
	}
	return out
}

func (p *proxy) stat(t *testing.T, name string) int64 {
	t.Helper()
	return p.stats(t, name)[name]
}

// awaitStat waits for the stat called name to exceed floor.
func (p *proxy) awaitStat(t *testing.T, name string, floor int64) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); p.stat(t, name) <= floor; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for stat %s to exceed %d", name, floor)
		}
	}
}

// awaitUpstreamClose runs closeFn and waits for Envoy to see a connection to
// cluster close, so that the next request has to dial again.
func (p *proxy) awaitUpstreamClose(t *testing.T, cluster string, closeFn func()) {
	t.Helper()
	name := "cluster." + cluster + ".upstream_cx_destroy"
	before := p.stat(t, name)
	closeFn()
	p.awaitStat(t, name, before)
}

// delta is a required change in one of the stats that proxy.stats returns.
type delta struct {
	stat  string
	n     int64
	exact bool
}

func atLeast(stat string, n int64) delta { return delta{stat, n, false} }
func exactly(stat string, n int64) delta { return delta{stat, n, true} }

// track returns a function that checks how the ate_ingress_cache stats and
// extProcCalls have changed since the call to track.
func (p *proxy) track(t *testing.T) func(...delta) {
	t.Helper()
	before := p.stats(t, "ate_ingress_cache")
	return func(want ...delta) {
		t.Helper()
		after := p.stats(t, "ate_ingress_cache")
		for _, d := range want {
			got := after[d.stat] - before[d.stat]
			if d.exact && got != d.n {
				t.Fatalf("%s changed by %d, want %d", d.stat, got, d.n)
			} else if got < d.n {
				t.Fatalf("%s changed by %d, want at least %d", d.stat, got, d.n)
			}
		}
	}
}

// recv returns the next value from ch.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func requireNoLeakedHeaders(t *testing.T, workers ...*mockWorker) {
	t.Helper()
	for _, w := range workers {
		if replay, actor := w.leakedReplayHdr.Load(), w.leakedActorHdr.Load(); replay+actor > 0 {
			t.Fatalf("the actor on %s got %d requests with %s and %d with %s, want 0", w.ip, replay, replayGuardHeader, actor, atenet.TargetActorHeader)
		}
	}
}

func TestIngressCache_EnvoyIntegration(t *testing.T) {
	requireDocker(t)
	image := resolveEnvoyImage(t)

	workers := startWorkers(t, false, workerIPs...)
	workerA, workerB, workerC := workers[0], workers[1], workers[2]
	extProc := startMockExtProc(t, workerA.port)
	// The body timeout leaves a cache hit's body time to arrive on a busy
	// machine. Two subtests wait for it to pass.
	const bodyTimeoutMs = 200
	envoy := startProxy(t, image, extProc, 4096, bodyTimeoutMs, false)

	// Warm the cache for sharedActor here so that each subtest passes alone
	// under -run.
	const sharedActor = "team-a/unary-1"
	extProc.Place(sharedActor, workerA)
	envoy.echo(t, sharedActor, "warm-up")

	t.Run("WarmUnaryGRPC", func(t *testing.T) {
		check := envoy.track(t)
		for i := range 5 {
			envoy.echo(t, sharedActor, fmt.Sprintf("warm-unary-%d", i))
		}
		check(exactly(extProcCalls, 0), atLeast("hit", 5))
	})

	t.Run("ServerStreamingGRPC", func(t *testing.T) {
		check := envoy.track(t)
		stream, err := envoy.client.EchoStream(actorCtx(t, sharedActor), &grpcechopb.EchoStreamRequest{Message: "stream-hello", Count: 4})
		if err != nil {
			t.Fatalf("EchoStream: %v", err)
		}
		for i := range int32(4) {
			if msg, err := stream.Recv(); err != nil || msg.GetMessage() != "stream-hello" || msg.GetIndex() != i {
				t.Fatalf("EchoStream recv %d: msg=%v err=%v", i, msg, err)
			}
		}
		if _, err := stream.Recv(); err != io.EOF {
			t.Fatalf("EchoStream: got %v, want EOF", err)
		}
		check(exactly(extProcCalls, 0), atLeast("hit", 1))
	})

	t.Run("Stale421BodyReplay", func(t *testing.T) {
		const actor = "team-a/stale-421"
		extProc.Place(actor, workerA)
		envoy.echo(t, actor, "seed-421")
		workerA.Deactivate(actor)
		extProc.Place(actor, workerB)

		check := envoy.track(t)
		served := workerB.reqCount.Load()
		envoy.echo(t, actor, "exact-grpc-body-replayed-after-421-"+strings.Repeat("Z", 512))
		check(atLeast("replay", 1))
		if workerB.reqCount.Load() <= served {
			t.Fatalf("worker B did not receive the replayed request")
		}
	})

	t.Run("Stale503UFBodyReplay", func(t *testing.T) {
		const actor = "team-a/stale-uf"
		extProc.Place(actor, workerC)
		envoy.echo(t, actor, "seed-uf")

		// With worker C stopped, Envoy's next dial is refused. Envoy answers
		// with a local 503 UF, which a gRPC client sees as status 14.
		envoy.awaitUpstreamClose(t, "actor_original_dst_h2", func() {
			workerC.Stop()
			extProc.Place(actor, workerB)
		})

		check := envoy.track(t)
		envoy.echo(t, actor, "exact-grpc-body-replayed-after-503-UF-"+strings.Repeat("Q", 256))
		check(atLeast("replay", 1))
	})

	t.Run("OversizedBypass", func(t *testing.T) {
		check := envoy.track(t)
		big := strings.Repeat("H", 5000)
		envoy.do(t, http.MethodPost, "/echo", sharedActor, strings.NewReader(big)).want(t, http.StatusOK, big)
		envoy.echo(t, sharedActor, strings.Repeat("G", 5000))
		check(atLeast(extProcCalls, 2), atLeast("bypass", 2), atLeast("bypass_body_too_large", 2))
	})

	t.Run("SlowContentLengthTimeout", func(t *testing.T) {
		check := envoy.track(t)
		part1, part2 := "first-16-bytes!!", strings.Repeat("S", 48)
		pr, pw := io.Pipe()
		req := newRequest(t, http.MethodPost, envoy.url+"/echo", sharedActor, pr)
		req.ContentLength = int64(len(part1 + part2))
		timeouts := envoy.stat(t, "bypass_body_timeout")
		resp := sendAsync(req)
		_, _ = io.WriteString(pw, part1)
		// Send the rest once body_buffer_timeout_ms has passed.
		envoy.awaitStat(t, "bypass_body_timeout", timeouts)
		_, _ = io.WriteString(pw, part2)
		_ = pw.Close()
		recv(t, resp, "the slow POST").want(t, http.StatusOK, part1+part2)
		check(exactly(extProcCalls, 1), atLeast("bypass", 1), atLeast("bypass_body_timeout", 1))
	})

	t.Run("InteractiveBidiGRPCTimeout", func(t *testing.T) {
		check := envoy.track(t)
		stream, err := envoy.client.EchoBidi(actorCtx(t, sharedActor))
		if err != nil {
			t.Fatalf("EchoBidi: %v", err)
		}
		// Each reply has to arrive while the request is still open, so the
		// filter cannot hold the stream until the client half-closes.
		for i := range int32(2) {
			msg := fmt.Sprintf("bidi-frame-%d", i+1)
			if err := stream.Send(&grpcechopb.EchoRequest{Message: msg}); err != nil {
				t.Fatalf("EchoBidi send %d: %v", i, err)
			}
			if r, err := stream.Recv(); err != nil || r.GetMessage() != msg || r.GetIndex() != i {
				t.Fatalf("EchoBidi recv %d: r=%v err=%v", i, r, err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("EchoBidi CloseSend: %v", err)
		}
		if _, err := stream.Recv(); err != io.EOF {
			t.Fatalf("EchoBidi: got %v, want EOF", err)
		}
		check(exactly(extProcCalls, 1), atLeast("bypass_body_timeout", 1))
	})

	t.Run("RequestTrailersBypass", func(t *testing.T) {
		check := envoy.track(t)
		req := newRequest(t, http.MethodPost, envoy.url+"/echo", sharedActor, chunked("body-with-trailers"))
		req.Trailer = http.Header{"X-Client-Trailer": {"trailer-ok"}}
		resp := send(req)
		resp.want(t, http.StatusOK, "body-with-trailers")
		if got := resp.Header.Get("X-Seen-Trailer"); got != "trailer-ok" {
			t.Fatalf("actor saw trailer %q, want trailer-ok", got)
		}
		check(exactly(extProcCalls, 1), atLeast("bypass", 1), atLeast("bypass_request_trailers", 1))
	})

	t.Run("Actor302Passthrough", func(t *testing.T) {
		check := envoy.track(t)
		resp := envoy.do(t, http.MethodPost, "/redirect302", sharedActor, strings.NewReader("small-post-body"))
		resp.want(t, http.StatusFound, "")
		if got := resp.Header.Get("Location"); got != "https://example.com/after-post" {
			t.Fatalf("Location = %q, want the actor's", got)
		}
		check(exactly(extProcCalls, 0), atLeast("hit", 1))
	})

	t.Run("ReplayGuardLoopPrevention", func(t *testing.T) {
		const actor = "team-a/replay-guard"
		extProc.Place(actor, workerA)
		envoy.echo(t, actor, "seed-rg")

		// The filter strips a forged replay-guard header and the request
		// still hits the cache.
		check := envoy.track(t)
		envoy.echo(t, actor, "spoof-check", replayGuardHeader, "forged-value")
		check(exactly(extProcCalls, 0), atLeast("hit", 1))

		// When the replay gets 421 too, the request fails after one replay
		// through ext_proc.
		workerA.Deactivate(actor)
		check = envoy.track(t)
		if _, err := envoy.client.Echo(actorCtx(t, actor), &grpcechopb.EchoRequest{Message: "must-not-loop"}); err == nil {
			t.Fatalf("Echo succeeded with the actor active on no worker")
		}
		check(exactly("replay", 1), exactly(extProcCalls, 1))
		requireNoLeakedHeaders(t, workerA, workerB)
	})

	t.Run("DefaultBodyCachingDisabled", func(t *testing.T) {
		noBody := startProxy(t, image, extProc, 0, bodyTimeoutMs, false)

		// A bodiless GET warms the cache and the next one hits it.
		noBody.do(t, http.MethodGet, "/echo", sharedActor, nil).want(t, http.StatusOK, "")
		check := noBody.track(t)
		noBody.do(t, http.MethodGet, "/echo", sharedActor, nil).want(t, http.StatusOK, "")
		check(exactly(extProcCalls, 0), atLeast("hit", 1))

		// With max_cached_body_bytes == 0, unary gRPC bypasses the cache.
		check = noBody.track(t)
		noBody.echo(t, sharedActor, "bypass-by-default")
		check(exactly(extProcCalls, 1), exactly("hit", 0), atLeast("bypass", 1))
	})

	t.Run("UpstreamConnectH2", func(t *testing.T) {
		connectWorkers := startWorkers(t, true, workerIPs[:2]...)
		cwA, cwB := connectWorkers[0], connectWorkers[1]
		connectExtProc := startMockExtProc(t, cwA.port)
		connectEnvoy := startProxy(t, image, connectExtProc, 4096, bodyTimeoutMs, true)

		// Closing an idle H2 CONNECT tunnel leaves the cache entry unspoiled.
		// The next request gets 421 on CONNECT, which marks the entry stale.
		// The filter then restores ate-target-actor, which the route removed,
		// and replays the buffered body to worker B.
		t.Run("IdleSuspendReplaysBufferedBody", func(t *testing.T) {
			const actor = "team-c/connect-idle"
			connectExtProc.Place(actor, cwA)
			connectEnvoy.echo(t, actor, "connect-cold")

			check := connectEnvoy.track(t)
			connectEnvoy.echo(t, actor, "connect-warm")
			check(exactly(extProcCalls, 0), atLeast("hit", 1))

			connectEnvoy.awaitUpstreamClose(t, "actor_tunnel_http2", func() {
				cwA.Deactivate(actor)
				connectExtProc.Place(actor, cwB)
			})

			check = connectEnvoy.track(t)
			payload := "replayed-over-upstream-connect-" + strings.Repeat("C", 512)
			connectEnvoy.echo(t, actor, payload)
			check(atLeast("marked_stale", 1), atLeast("replay", 1), exactly("marked_spoiled", 0))
			if got := cwB.ExecCount(payload); got != 1 {
				t.Fatalf("worker B executed the replayed payload %d times, want 1", got)
			}
			requireNoLeakedHeaders(t, cwA, cwB)
		})

		// Stream 1 blocks inside worker A before it sends response headers.
		// Stream 2 completes on the same H2 CONNECT tunnel, which clears
		// tunnel_watcher's request_outstanding flag for that connection. A
		// refused HTTP/1.1 CONNECT then marks the entry stale. Closing the H2
		// tunnel must still mark the entry spoiled, through
		// entry.awaiting_response, so that stream 1 is not replayed onto
		// worker B.
		t.Run("MidFlightMultiplexedH2SuspendDoesNotReplay", func(t *testing.T) {
			const actor, blockMsg = "team-c/connect-inflight", "non-idempotent-side-effect"
			connectExtProc.Place(actor, cwA)
			connectEnvoy.echo(t, actor, "seed-inflight")

			reached, release := cwA.BlockOn(blockMsg)
			defer release()
			stream1, ctx := make(chan error, 1), actorCtx(t, actor)
			go func() {
				_, err := connectEnvoy.client.Echo(ctx, &grpcechopb.EchoRequest{Message: blockMsg})
				stream1 <- err
			}()
			recv(t, reached, "stream 1 to reach worker A")
			connectEnvoy.echo(t, actor, "concurrent-fast")

			// Worker A refuses new CONNECTs but keeps the H2 tunnel open. A
			// GET uses actor_tunnel_http1, so its CONNECT is refused and marks
			// the entry stale while stream 1 is still open.
			cwA.RejectNew(actor)
			connectExtProc.Place(actor, cwB)
			check := connectEnvoy.track(t)
			if resp := connectEnvoy.do(t, http.MethodGet, "/echo", actor, nil); resp.err != nil {
				t.Fatalf("stale probe GET: %v", resp.err)
			}
			check(atLeast("marked_stale", 1))

			// Close the H2 tunnel while stream 1 still awaits response headers.
			cwA.Deactivate(actor)
			if err := recv(t, stream1, "stream 1 to fail after the tunnel closed"); err == nil {
				t.Fatal("stream 1 succeeded, so it was replayed onto worker B")
			}
			check(atLeast("marked_spoiled", 1))
			if a, b := cwA.ExecCount(blockMsg), cwB.ExecCount(blockMsg); a != 1 || b != 0 {
				t.Fatalf("workers A and B executed %q %d and %d times, want 1 and 0", blockMsg, a, b)
			}
		})
	})

	t.Run("ChunkedUploadOverCapAt1MiBLimit", func(t *testing.T) {
		const actor = "team-a/chunked-1mib"
		const capBytes = 1 << 20 // the largest max_cached_body_bytes the filter accepts
		capped := startProxy(t, image, extProc, capBytes, 5000, false)
		extProc.Place(actor, workerA)
		capped.do(t, http.MethodGet, "/echo", actor, nil).want(t, http.StatusOK, "")

		// A chunked 2 MiB POST exceeds the cap. It bypasses to ext_proc and
		// does not fail with 413.
		check := capped.track(t)
		over := strings.Repeat("U", 2*capBytes)
		capped.do(t, http.MethodPost, "/echo", actor, chunked(over)).want(t, http.StatusOK, over)
		check(exactly(extProcCalls, 1), atLeast("bypass", 1), atLeast("bypass_body_too_large", 1))

		// A chunked POST of exactly 1 MiB is buffered and replayed after 421.
		workerA.Deactivate(actor)
		extProc.Place(actor, workerB)
		check = capped.track(t)
		atCap := strings.Repeat("M", capBytes)
		capped.do(t, http.MethodPost, "/echo", actor, chunked(atCap)).want(t, http.StatusOK, atCap)
		check(atLeast("replay", 1))
	})

	// A cache entry that goes away while a POST is buffering makes the POST a
	// miss, which goes to ext_proc.
	t.Run("InvalidatedWhileBuffering", func(t *testing.T) {
		const actor, requests = "team-a/inv-while-buffering", "http.ingress_http.downstream_rq_total"
		slow := startProxy(t, image, extProc, 4096, 5000, false)
		extProc.Place(actor, workerA)
		slow.do(t, http.MethodGet, "/echo", actor, nil).want(t, http.StatusOK, "")

		// The POST is buffering once Envoy has counted its headers.
		check := slow.track(t)
		before := slow.stat(t, requests)
		pr, pw := io.Pipe()
		post := sendAsync(newRequest(t, http.MethodPost, slow.url+"/echo", actor, pr))
		_, _ = io.WriteString(pw, "part1")
		slow.awaitStat(t, requests, before)

		// Evict the entry without relearning it: worker A answers 421 to both
		// the cache hit and its replay.
		workerA.Deactivate(actor)
		if resp := slow.do(t, http.MethodGet, "/ping", actor, nil); resp.err != nil {
			t.Fatalf("eviction GET: %v", resp.err)
		}

		// With the actor on worker B, the POST succeeds through ext_proc.
		extProc.Place(actor, workerB)
		_, _ = io.WriteString(pw, "part2")
		_ = pw.Close()
		recv(t, post, "the buffered POST").want(t, http.StatusOK, "part1part2")
		check(atLeast("miss_invalidated_while_buffering", 1), exactly("bypass_body_timeout", 0))
	})
}
