//  Copyright 2026 The Agent Substrate Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
package steps

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
	"go.ate.dev/substrate/cmd/ate-setup/internal/render"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
)

const (
	firecrackerAssetsPrefix          = "firecracker-assets"
	firecrackerSandboxConfigTemplate = "manifests/ate-install/sandboxconfig-firecracker.yaml.tmpl"
	firecrackerBinaryPath            = "manifests/ate-install/firecracker/firecracker"
)

// firecrackerSupportedArches are the architectures the template pins digests for.
var firecrackerSupportedArches = []string{"amd64", "arm64"}

// FirecrackerPrepared holds the validated target bucket and per-architecture
// asset digests computed by PrepareFirecrackerVMDeps before the cluster is
// touched.
type FirecrackerPrepared struct {
	bucket  string
	digests map[string]string // arch -> sha256 of the firecracker binary
}

// firecrackerArches returns the architectures to stage: only the host
// architecture on Kind (where nodes always match runtime.GOARCH, and where
// manifests/ate-install/firecracker/firecracker is the only binary checked
// in), and both amd64 and arm64 on non-Kind clusters.
func (e *Env) firecrackerArches() []string {
	if e.Cfg != nil && e.Cfg.Kind {
		return []string{runtime.GOARCH}
	}
	return firecrackerSupportedArches
}

// PrepareFirecrackerVMDeps validates the firecracker prerequisites and the
// checked-in binary's digest against firecrackerSandboxConfigTemplate before
// any cluster resources are modified.
func (e *Env) PrepareFirecrackerVMDeps(ctx context.Context) (*FirecrackerPrepared, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	log.Step("prepare_firecracker_deps")

	// The same shared asset bucket microVM uses (ate-snapshots on Kind,
	// <BucketName>-assets on GKE): one bucket, one prefix per sandbox class.
	bucket, err := e.microVMBucket()
	if err != nil {
		return nil, err
	}
	digests, err := loadFirecrackerAssetDigests(e.Cfg.Manifest("sandboxconfig-firecracker.yaml.tmpl"))
	if err != nil {
		return nil, err
	}

	for _, arch := range e.firecrackerArches() {
		if arch != runtime.GOARCH {
			return nil, fmt.Errorf("firecracker binary for arch %q is not staged in this checkout (only %s/%s is checked in); non-Kind staging is not set up yet", arch, firecrackerBinaryPath, runtime.GOARCH)
		}
		want, ok := digests[arch]
		if !ok {
			return nil, fmt.Errorf("%s has no firecracker digest for arch %q", firecrackerSandboxConfigTemplate, arch)
		}
		got, err := fileSHA256(e.Cfg.Path(firecrackerBinaryPath))
		if err != nil {
			return nil, err
		}
		if got != want {
			return nil, fmt.Errorf("%s sha256 mismatch (pinned in %s): got %s, want %s", firecrackerBinaryPath, firecrackerSandboxConfigTemplate, got, want)
		}
	}

	return &FirecrackerPrepared{bucket: bucket, digests: digests}, nil
}

// loadFirecrackerAssetDigests reads the expected per-architecture SHA-256
// digest of the firecracker binary from the default version of
// sandboxconfig-firecracker.yaml.tmpl.
func loadFirecrackerAssetDigests(tmplPath string) (map[string]string, error) {
	rendered, err := render.Template(
		tmplPath,
		map[string]string{
			"BUCKET_SCHEME":     "gs",
			"ASSET_BUCKET_NAME": "placeholder",
		},
		nil,
	)
	if err != nil {
		return nil, err
	}
	objs, err := kube.DecodeManifestBytes(rendered)
	if err != nil {
		return nil, err
	}
	if len(objs) != 1 {
		return nil, fmt.Errorf("%s decoded to %d objects, want 1", tmplPath, len(objs))
	}
	var sc atev1.SandboxConfig
	if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(objs[0].Object, &sc); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", tmplPath, err)
	}
	defaultVer, ok := sc.Spec.DefaultVersionConfig()
	if !ok {
		return nil, fmt.Errorf("%s has no enabled version matching defaultVersion %q", tmplPath, sc.Spec.DefaultVersion)
	}

	out := make(map[string]string, len(firecrackerSupportedArches))
	for _, arch := range firecrackerSupportedArches {
		archAssets, ok := defaultVer.Assets[arch]
		if !ok {
			return nil, fmt.Errorf("%s default version %q has no assets for arch %q", tmplPath, defaultVer.Name, arch)
		}
		af, ok := archAssets["firecracker"]
		if !ok || af.SHA256 == "" {
			return nil, fmt.Errorf("%s default version %q arch %q missing sha256 for %q", tmplPath, defaultVer.Name, arch, "firecracker")
		}
		wantSuffix := fmt.Sprintf("/%s/%s/%s", firecrackerAssetsPrefix, arch, af.SHA256)
		if !strings.HasSuffix(af.URL, wantSuffix) {
			return nil, fmt.Errorf("%s default version %q arch %q url %q does not end with %q", tmplPath, defaultVer.Name, arch, af.URL, wantSuffix)
		}
		out[arch] = af.SHA256
	}
	return out, nil
}

// applyFirecrackerSandboxConfig stages the checked-in firecracker binary into
// in-cluster rustfs on Kind and applies the cluster-wide `firecracker`
// SandboxConfig.
func (e *Env) applyFirecrackerSandboxConfig(ctx context.Context, prep *FirecrackerPrepared) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	log.Step("deploy_firecracker_sandboxconfig")

	if e.Cfg.Kind {
		log.Infof("Staging firecracker binary to in-cluster rustfs bucket %s (%s/)...", prep.bucket, firecrackerAssetsPrefix)
		if err := e.stageFirecrackerAssetsToRustfs(ctx, prep.bucket, prep.digests); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("non-Kind firecracker asset staging is not set up yet")
	}

	log.Infof("Applying firecracker SandboxConfig from %s...", firecrackerSandboxConfigTemplate)
	rendered, err := render.Template(
		e.Cfg.Manifest("sandboxconfig-firecracker.yaml.tmpl"),
		map[string]string{
			"BUCKET_SCHEME":     e.microVMBucketScheme(),
			"ASSET_BUCKET_NAME": prep.bucket,
		},
		nil,
	)
	if err != nil {
		return err
	}
	if err := e.Kube.ApplyBytes(ctx, rendered); err != nil {
		return err
	}
	log.Infof("Done. Installed cluster-wide firecracker SandboxConfig.")
	return nil
}

// stageFirecrackerAssetsToRustfs uploads the checked-in firecracker binary
// for each of e.firecrackerArches() into the shared in-cluster rustfs bucket,
// the same instance and mechanism microVM's assets use.
func (e *Env) stageFirecrackerAssetsToRustfs(ctx context.Context, bucket string, digests map[string]string) error {
	ns := e.Namespace()
	timeout := e.Cfg.WaitTimeout(MicroVMStageTimeout)
	log.Infof(">> Waiting for rustfs in namespace %s...", ns)
	if err := e.Kube.RolloutStatus(ctx, kube.KindDeployment, ns, "rustfs", timeout); err != nil {
		return err
	}
	if err := e.Kube.WaitJobComplete(ctx, ns, "rustfs-bucket-init", timeout); err != nil {
		return err
	}

	node, err := e.rustfsNodeName(ctx, ns)
	if err != nil {
		return err
	}
	svc, err := e.Kube.Typed.CoreV1().Services(ns).Get(ctx, "rustfs", metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("while getting service %s/rustfs: %w", ns, err)
	}
	if svc.Spec.ClusterIP == "" || svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return fmt.Errorf("service %s/rustfs has no ClusterIP", ns)
	}
	endpoint := "http://" + net.JoinHostPort(svc.Spec.ClusterIP, "9000")

	// Credentials and region are fixed in manifests/ate-install/kind/rustfs.yaml.
	awsCLIArgs := func(args ...string) []string {
		return append([]string{
			"run", "--rm", "-i",
			"--network", "container:" + node,
			"-e", "AWS_ACCESS_KEY_ID=rustfsadmin",
			"-e", "AWS_SECRET_ACCESS_KEY=rustfsadmin",
			"-e", "AWS_REGION=us-east-1",
			"-e", "AWS_ENDPOINT_URL=" + endpoint,
			rustfsAWSCLIImage,
		}, args...)
	}
	awsCLI := func(stdin io.Reader, args ...string) error {
		return e.runCmd(ctx, stdin, "docker", awsCLIArgs(args...)...)
	}

	if bucket != defaultKindMicroVMBucket {
		if _, err := e.runCmdOutput(ctx, "docker", awsCLIArgs("s3api", "head-bucket", "--bucket", bucket)...); err != nil {
			if err := awsCLI(nil, "s3api", "create-bucket", "--bucket", bucket); err != nil {
				return fmt.Errorf("while creating bucket %s in rustfs: %w", bucket, err)
			}
		}
	}

	prefixURL := fmt.Sprintf("s3://%s/%s/", bucket, firecrackerAssetsPrefix)
	lsOut, _ := e.runCmdOutput(ctx, "docker", awsCLIArgs("s3", "ls", "--recursive", prefixURL)...)
	existing := fieldsSet(lsOut)

	log.Infof(">> Uploading firecracker binary to %s via %s (netns of %s)...", prefixURL, endpoint, node)
	for _, arch := range e.firecrackerArches() {
		sha := digests[arch]
		key := fmt.Sprintf("%s/%s/%s", firecrackerAssetsPrefix, arch, sha)
		if existing[key] {
			log.Infof("   %s/firecracker (%s) already in s3://%s; skipping.", arch, sha, bucket)
			continue
		}
		log.Infof("   %s/firecracker -> %s", arch, key)
		file, err := os.Open(e.Cfg.Path(firecrackerBinaryPath))
		if err != nil {
			return err
		}
		dst := fmt.Sprintf("s3://%s/%s", bucket, key)
		err = awsCLI(file, "s3", "cp", "-", dst)
		_ = file.Close()
		if err != nil {
			return fmt.Errorf("while uploading %s/firecracker to rustfs: %w", arch, err)
		}
	}

	log.Infof(">> Done. Verify:")
	return awsCLI(nil, "s3", "ls", "--recursive", prefixURL)
}
