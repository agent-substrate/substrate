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

// Package testenv starts an etcd and kube-apiserver control plane shared by
// the repo's apiserver-backed test packages.
package testenv

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

// kubeVersion pins the envtest control plane to the newest *installed* 1.36
// patch, downloading one only on a cold cache. Keep the minor in
// step with k8s.io/* in go.mod.
const kubeVersion = "1.36.x"

const (
	startTimeout  = 30 * time.Second // per readiness probe
	startAttempts = 3                // retry early exits from port bind races
)

// Start launches a kube-apiserver+etcd pair with the repo CRDs installed and
// returns a client config plus a stop function. Call it from TestMain.
//
// Under -short it exits the test binary with success instead: a cold binary
// cache needs a download, so `go test -short ./...` always works offline.
func Start() (*rest.Config, func()) {
	if !flag.Parsed() {
		flag.Parse()
	}
	if testing.Short() {
		fmt.Fprintln(os.Stderr, "skipping testenv-backed package in -short mode")
		os.Exit(0)
	}

	root, err := repoRoot()
	if err != nil {
		fatal(err)
	}
	binDir, err := binaryAssetsDir(root)
	if err != nil {
		fatal(err)
	}

	cfg, cp, err := startControlPlaneWithRetry(context.Background(), binDir, startAttempts)
	if err != nil {
		fatal(fmt.Errorf("testenv start: %w", err))
	}
	return cfg, func() {
		if err := cp.stop(); err != nil {
			fmt.Fprintf(os.Stderr, "testenv stop: %v\n", err)
		}
	}
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "%v\n", err)
	os.Exit(1)
}

func startControlPlaneWithRetry(ctx context.Context, binDir string, attempts int) (*rest.Config, *controlPlane, error) {
	var lastErr error
	for range attempts {
		cfg, cp, err := startControlPlane(ctx, binDir)
		if err == nil {
			return cfg, cp, nil
		}
		lastErr = err
		// only retry early exits (such as a port bind race); fail fast on
		// timeouts, missing binaries, or CRD errors
		if !errors.Is(err, errProcessExited) || ctx.Err() != nil {
			break
		}
	}
	return nil, nil, lastErr
}

type controlPlane struct {
	workDir   string
	etcd      *process
	apiserver *process

	stopOnce sync.Once
	stopErr  error
}

func startControlPlane(ctx context.Context, binDir string) (*rest.Config, *controlPlane, error) {
	cp := &controlPlane{}
	cfg, err := cp.start(ctx, binDir)
	if err != nil {
		_ = cp.stop()
		return nil, nil, err
	}
	return cfg, cp, nil
}

func (cp *controlPlane) start(ctx context.Context, binDir string) (*rest.Config, error) {
	workDir, err := os.MkdirTemp("", "substrate-testenv-*")
	if err != nil {
		return nil, fmt.Errorf("create work dir: %w", err)
	}
	cp.workDir = workDir

	etcdDataDir := filepath.Join(workDir, "etcd")
	certDir := filepath.Join(workDir, "certs")
	if err := os.Mkdir(etcdDataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create etcd data dir: %w", err)
	}
	if err := os.Mkdir(certDir, 0o700); err != nil {
		return nil, fmt.Errorf("create cert dir: %w", err)
	}

	pki, err := generatePKI(certDir)
	if err != nil {
		return nil, fmt.Errorf("generate pki: %w", err)
	}
	httpClient, err := pki.httpClient()
	if err != nil {
		return nil, fmt.Errorf("create readiness client: %w", err)
	}

	etcdClientURL, err := cp.startEtcd(ctx, binDir, etcdDataDir, pki, httpClient)
	if err != nil {
		return nil, err
	}
	apiURL, err := cp.startAPIServer(ctx, binDir, certDir, etcdClientURL, pki, httpClient)
	if err != nil {
		return nil, err
	}

	cfg := &rest.Config{
		Host: apiURL,
		// disable client-go's default 5 QPS throttle for parallel test suites
		QPS: -1,
		TLSClientConfig: rest.TLSClientConfig{
			CAData:   pki.caPEM,
			CertData: pki.adminCertPEM,
			KeyData:  pki.adminKeyPEM,
		},
	}
	if err := installCRDs(ctx, cfg); err != nil {
		return nil, fmt.Errorf("install CRDs: %w", err)
	}
	return cfg, nil
}

func (cp *controlPlane) startEtcd(ctx context.Context, binDir, dataDir string, pki *certBundle, httpClient *http.Client) (string, error) {
	// also reserve a peer port so single-node etcd does not bind default :2380
	// and collide across parallel test binaries
	ports, err := reservePorts(2)
	if err != nil {
		return "", fmt.Errorf("allocate etcd ports: %w", err)
	}
	clientURL := fmt.Sprintf("https://127.0.0.1:%d", ports[0])
	peerURL := fmt.Sprintf("http://127.0.0.1:%d", ports[1])

	// mTLS on etcd prevents cross-talk if parallel test binaries race on a port
	proc, err := startProcess(filepath.Join(binDir, "etcd"),
		"--data-dir="+dataDir,
		"--listen-client-urls="+clientURL,
		"--advertise-client-urls="+clientURL,
		"--listen-peer-urls="+peerURL,
		"--cert-file="+pki.servingCertPath,
		"--key-file="+pki.servingKeyPath,
		"--trusted-ca-file="+pki.caPath,
		"--client-cert-auth=true",
		"--unsafe-no-fsync=true", // test data is discarded on stop
	)
	if err != nil {
		return "", fmt.Errorf("start etcd: %w", err)
	}
	cp.etcd = proc
	if err := proc.waitHTTP(ctx, clientURL+"/health", httpClient, 50*time.Millisecond, startTimeout); err != nil {
		return "", err
	}
	return clientURL, nil
}

func (cp *controlPlane) startAPIServer(ctx context.Context, binDir, certDir, etcdClientURL string, pki *certBundle, httpClient *http.Client) (string, error) {
	// allocate after etcd is up to minimize the close-to-bind window
	ports, err := reservePorts(1)
	if err != nil {
		return "", fmt.Errorf("allocate apiserver port: %w", err)
	}
	apiURL := fmt.Sprintf("https://127.0.0.1:%d", ports[0])

	proc, err := startProcess(filepath.Join(binDir, "kube-apiserver"),
		"--etcd-servers="+etcdClientURL,
		"--etcd-cafile="+pki.caPath,
		"--etcd-certfile="+pki.adminCertPath,
		"--etcd-keyfile="+pki.adminKeyPath,
		"--advertise-address=127.0.0.1",
		"--bind-address=127.0.0.1",
		"--secure-port="+strconv.Itoa(ports[0]),
		// keep kube-apiserver from falling back to /var/run/kubernetes
		"--cert-dir="+certDir,
		"--tls-cert-file="+pki.servingCertPath,
		"--tls-private-key-file="+pki.servingKeyPath,
		"--client-ca-file="+pki.caPath,
		"--service-account-issuer="+apiURL+"/",
		"--service-account-key-file="+pki.saPubPath,
		"--service-account-signing-key-file="+pki.saKeyPath,
		"--service-cluster-ip-range=10.0.0.0/24",
		"--authorization-mode=RBAC",
		// no controller-manager runs to create default ServiceAccounts
		"--disable-admission-plugins=ServiceAccount",
		"--allow-privileged=true",
		// match the ClusterTrustBundle API enabled in the kind deployment;
		// Kubernetes 1.36 serves this resource through v1beta1
		"--feature-gates=ClusterTrustBundle=true",
		"--runtime-config=certificates.k8s.io/v1beta1/clustertrustbundles=true",
	)
	if err != nil {
		return "", fmt.Errorf("start kube-apiserver: %w", err)
	}
	cp.apiserver = proc
	if err := proc.waitHTTP(ctx, apiURL+"/readyz", httpClient, 100*time.Millisecond, startTimeout); err != nil {
		return "", err
	}
	// system namespaces are created asynchronously after /readyz turns 200
	if err := proc.waitHTTP(ctx, apiURL+"/api/v1/namespaces/default", httpClient, 50*time.Millisecond, startTimeout); err != nil {
		return "", err
	}
	return apiURL, nil
}

func (cp *controlPlane) stop() error {
	cp.stopOnce.Do(func() {
		var errs []error
		if cp.apiserver != nil {
			if err := cp.apiserver.stop(); err != nil {
				errs = append(errs, fmt.Errorf("stop kube-apiserver: %w", err))
			}
		}
		if cp.etcd != nil {
			if err := cp.etcd.stop(); err != nil {
				errs = append(errs, fmt.Errorf("stop etcd: %w", err))
			}
		}
		if cp.workDir != "" {
			if err := os.RemoveAll(cp.workDir); err != nil {
				errs = append(errs, fmt.Errorf("remove work dir: %w", err))
			}
		}
		cp.stopErr = errors.Join(errs...)
	})
	return cp.stopErr
}

// reservePorts allocates n distinct local TCP ports by keeping all probe
// listeners open until every port is picked.
func reservePorts(n int) ([]int, error) {
	listeners := make([]net.Listener, 0, n)
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	ports := make([]int, 0, n)
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	return ports, nil
}

// binaryAssetsDir resolves the envtest (kubebuilder) binary assets directory,
// downloading it on first use via `setup-envtest`, and returns its path.
//
// The setup is guarded by a cross-process file lock. `go test ./...` runs the
// envtest-backed packages (cmd/atecontroller/internal/controllers,
// api/infra/k8s/ate/v1,
// cmd/credential-provider/kubernetes-secrets/internal/rbacauthz) as separate
// test binaries in parallel, and each one calls this during TestMain. On a cold
// cache, concurrent `setup-envtest use` invocations would otherwise race to
// download, extract, and exec the *shared* kubebuilder binaries — intermittently
// failing with "fork/exec .../etcd: text file busy" or "unable to create file
// ... from archive". Serializing the first download makes later callers hit a
// warm cache (a no-op path lookup).
func binaryAssetsDir(root string) (string, error) {
	unlock, err := lockEnvtestSetup()
	if err != nil {
		return "", err
	}
	defer unlock()

	cmd := exec.Command("bash", filepath.Join(root, "hack", "run-tool.sh"),
		"setup-envtest", "use", kubeVersion, "--print", "path")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("setup-envtest: %w (stderr: %s) — offline with no cached binaries? `go test -short ./...` skips envtest-backed packages", err, stderr.String())
	}
	return strings.TrimSpace(string(out)), nil
}

// lockEnvtestSetup takes an exclusive cross-process lock on a well-known file,
// returning a function that releases it.
//
// The lock lives at a fixed name under os.TempDir(). The concurrent callers are
// the per-package test binaries spawned by a single `go test ./...`; they
// inherit the same TMPDIR (or all fall back to the same OS default), so
// os.TempDir() resolves to the identical directory in every process and they all
// lock the same file. A machine/user-global location is the right scope here:
// the resource being guarded — the kubebuilder binary cache — is itself
// user-global (shared even across repo checkouts).
func lockEnvtestSetup() (func(), error) {
	lockPath := filepath.Join(os.TempDir(), "substrate-setup-envtest.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening envtest setup lock %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, fmt.Errorf("acquiring envtest setup lock: %w", err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

// repoRoot walks up from the CWD (the package directory, under `go test`) to
// the directory holding go.mod.
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("finding repo root: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("finding repo root: no go.mod above %s", dir)
		}
		dir = parent
	}
}
