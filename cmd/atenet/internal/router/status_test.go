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

package router

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/preview"
)

func TestStatuszEndpoint(t *testing.T) {
	dnsAddr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed determining dynamic port: %v", err)
	}
	l1, err := net.ListenTCP("tcp", dnsAddr)
	if err != nil {
		t.Fatalf("Failed creating listener: %v", err)
	}
	httpPort := l1.Addr().(*net.TCPAddr).Port
	l1.Close()

	// NewRouterServer builds a Kubernetes clientset for an ingress-serving
	// instance; point it at a kubeconfig whose server is never contacted so the
	// test stays off any real cluster.
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t))

	// Run() dials ateapi in mtls mode, which requires real TLS material; generate it.
	caPath, clientCertPath := writeTestTLSMaterial(t)

	statusAddr, err := NewRouterCmd(nil).Flags().GetString("status-address")
	if err != nil {
		t.Fatal(err)
	}
	cfg := routerConfig{
		Gates:         preview.NewForTest(t),
		Mode:          ModeIngress,
		Namespace:     "default",
		StatusPort:    httpPort,
		StatusAddr:    statusAddr,
		HttpsPort:     8443,
		EnvoyCertPath: clientCertPath,
		IngressAuth: ingressAuthConfig{
			ClientCAFile:     caPath,
			AllowedSPIFFEIDs: []string{"spiffe://cluster.local/ns/test/sa/client"},
		},
		XdsPort:            18000,
		ExtprocPort:        50051,
		ExtProcMaxRequests: defaultExtProcMaxRequests,
		MetricsAddr:        "127.0.0.1:0",
		HealthAddr:         "127.0.0.1:0",
		ParkedRequest:      ingress.DefaultParkedRequestConfig(),
		Auth: authConfig{
			AteapiCAFile:         caPath,
			AteapiClientCertPath: clientCertPath,
		},
	}

	srv, err := NewRouterServer(cfg)
	if err != nil {
		t.Fatalf("Failed generating router server: %v", err)
	}

	srv.extprocSrv = extproc.NewServer(cfg.ExtprocPort, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Inject recorded queries
	srv.extprocSrv.Recorder().Add(extproc.RecordedQuery{
		Timestamp: time.Now(),
		Client:    "127.0.0.1",
		Host:      "example.com",
		Path:      "/v1/test",
		Method:    "GET",
		Action:    "Matched test-actor",
		Target:    "10.0.0.5",
		Duration:  time.Millisecond * 10,
	})

	statusReady := make(chan struct{})
	go func() {
		close(statusReady)
		if runErr := srv.Run(ctx); runErr != nil && !strings.Contains(runErr.Error(), "context canceled") {
			t.Logf("status server Run returned unexpected error: %v", runErr)
		}
	}()

	<-statusReady

	statuszUrl := fmt.Sprintf("http://127.0.0.1:%d/statusz", httpPort)

	var resp *http.Response
	var getErr error
	for i := 0; i < 20; i++ {
		resp, getErr = http.Get(statuszUrl)
		if getErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if getErr != nil {
		t.Fatalf("Failed retrieving status request output details after retries: %v", getErr)
	}
	defer resp.Body.Close()

	htmlBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("Status details parsing operation error: %v", err)
	}
	content := string(htmlBytes)

	if !strings.Contains(content, "atenet Router Status") {
		t.Errorf("Status content missing expected header")
	}

	if !strings.Contains(content, "Matched test-actor") {
		t.Errorf("Recorded processed activities trace text is missing from HTML response output")
	}

	if !strings.Contains(content, "Request Parking") {
		t.Errorf("Status content missing Request Parking section")
	}

	// Verify format=json serialization integration checks
	jsonUrl := fmt.Sprintf("%s?format=json", statuszUrl)
	jsonResp, err := http.Get(jsonUrl)
	if err != nil {
		t.Fatalf("JSON format endpoint call resulted in error: %v", err)
	}
	defer jsonResp.Body.Close()

	var dashboard DashboardContext
	if err := json.NewDecoder(jsonResp.Body).Decode(&dashboard); err != nil {
		t.Fatalf("JSON decoding task completed in failure: %v", err)
	}

	if len(dashboard.Queries) != 1 {
		t.Errorf("Missing operations telemetry data elements inside raw serialized response json outputs")
	}

	if dashboard.Queries[0].Target != "10.0.0.5" {
		t.Errorf("Target parameters unassigned inside context payload context properties: found %s", dashboard.Queries[0].Target)
	}

	if !dashboard.Parking.Enabled {
		t.Errorf("expected parking reported as enabled in status JSON")
	}
	if dashboard.Parking.MaxParked != ingress.DefaultParkedRequestMax {
		t.Errorf("expected parking max_parked %d, got %d", ingress.DefaultParkedRequestMax, dashboard.Parking.MaxParked)
	}
}

// The router SA cannot read Services, so the IP must come from the
// kubelet-injected env var rather than an API lookup.
func TestGetRouterIP(t *testing.T) {
	tests := []struct {
		name    string
		svcName string
		envKey  string
		envVal  string
		want    string
	}{
		{name: "env var set", svcName: "atenet-router", envKey: "ATENET_ROUTER_SERVICE_HOST", envVal: "10.96.0.42", want: "10.96.0.42"},
		{name: "env var unset", svcName: "atenet-router", want: "Unavailable"},
		{name: "custom service name", svcName: "my-router", envKey: "MY_ROUTER_SERVICE_HOST", envVal: "10.96.0.7", want: "10.96.0.7"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{"ATENET_ROUTER_SERVICE_HOST", "MY_ROUTER_SERVICE_HOST"} {
				t.Setenv(k, "") // restores the original value on cleanup
				os.Unsetenv(k)
			}
			if tc.envKey != "" {
				t.Setenv(tc.envKey, tc.envVal)
			}
			s := &RouterServer{
				cfg:       routerConfig{Namespace: "default", RouterServiceName: tc.svcName},
				clientset: fake.NewSimpleClientset(), // no Service, like a forbidden lookup
			}
			if got := s.getRouterIP(context.Background()); got != tc.want {
				t.Errorf("getRouterIP() = %q, want %q", got, tc.want)
			}
		})
	}
}

// The manifest's router args, defaults included, keep /statusz off the pod IP.
func TestRouterManifestBindsStatusToLoopback(t *testing.T) {
	addr, err := routerManifestFlags(t).GetString("status-address")
	if err != nil {
		t.Fatalf("reading --status-address from the manifest args: %v", err)
	}
	// Port 0 binds any free port; only the address is under test.
	lis, err := routerConfig{StatusAddr: addr}.listenStatus()
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	if ip := lis.Addr().(*net.TCPAddr).IP; !ip.IsLoopback() {
		t.Errorf("--status-address %q in %s binds %s, which other pods can reach", addr, routerManifestPath, ip)
	}
}

func TestRouterServiceDoesNotExposeStatus(t *testing.T) {
	statusPort, err := routerManifestFlags(t).GetInt("status-port")
	if err != nil {
		t.Fatalf("reading --status-port from the manifest args: %v", err)
	}
	var service corev1.Service
	manifestObject(t, routerManifestPath, "Service", "atenet-router", &service)
	for _, port := range service.Spec.Ports {
		if port.Name == "status" || int(port.Port) == statusPort || port.TargetPort.IntValue() == statusPort || port.TargetPort.StrVal == "status" {
			t.Errorf("router Service exposes the status server: %+v", port)
		}
	}
}

// writeTestKubeconfig writes a kubeconfig pointing at an unreachable local
// server and returns its path. It satisfies client construction; any request
// made through the resulting clientset fails with a connection error.
func writeTestKubeconfig(t *testing.T) string {
	t.Helper()
	const kubeconfig = `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:1
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user: {}
`
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(path, []byte(kubeconfig), 0o600); err != nil {
		t.Fatalf("writing kubeconfig: %v", err)
	}
	return path
}

// writeTestTLSMaterial generates a self-signed certificate and writes a CA trust
// bundle and a client credential bundle to temp files, returning their paths.
// Run() (mtls mode) requires both to build its ateapi mTLS credentials.
func writeTestTLSMaterial(t *testing.T) (caPath, clientCertPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshaling key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	dir := t.TempDir()
	caPath = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatalf("writing CA file: %v", err)
	}
	clientCertPath = filepath.Join(dir, "client.pem")
	if err := os.WriteFile(clientCertPath, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatalf("writing client cert file: %v", err)
	}
	return caPath, clientCertPath
}
