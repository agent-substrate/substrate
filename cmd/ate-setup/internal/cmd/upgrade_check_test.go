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

package cmd

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	installlog "go.ate.dev/substrate/cmd/ate-setup/internal/log"
	"go.ate.dev/substrate/cmd/ate-setup/internal/upgradecheck"
)

func TestUpgradeCheckChecksTheFirstStepWithoutAClusterClient(t *testing.T) {
	oldPath := writeUpgradeCheckRecord(t, "prod", config.Succeeded, "v1.2.3", "")
	newPath := writeUpgradeCheckRecord(t, "prod", config.Succeeded, "v1.2.3", "v1.3.0")
	result, configReport, err := runUpgradeCheckCommand(t, oldPath, newPath)
	if err != nil {
		t.Fatalf("upgrade check: %v", err)
	}
	if result.Decision != upgradecheck.Ready {
		t.Errorf("Decision = %q, want %q", result.Decision, upgradecheck.Ready)
	}
	if env == nil || env.Kube != nil {
		t.Errorf("environment = %#v, want a local environment with no Kubernetes client", env)
	}
	if configReport != "" {
		t.Errorf("configuration report polluted command output: %q", configReport)
	}
}

func TestUpgradeCheckDoesNotTrustFailedRecords(t *testing.T) {
	for _, test := range []struct {
		name                string
		sourceOutcome       config.Outcome
		targetOutcome       config.Outcome
		wantMissingEvidence string
	}{
		{name: "source", sourceOutcome: config.Failed, targetOutcome: config.Succeeded, wantMissingEvidence: "successful source record"},
		{name: "target", sourceOutcome: config.Succeeded, targetOutcome: config.Failed, wantMissingEvidence: "successful target record"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldPath := writeUpgradeCheckRecord(t, "prod", test.sourceOutcome, "v1.2.3", "")
			newPath := writeUpgradeCheckRecord(t, "prod", test.targetOutcome, "v1.2.3", "v1.3.0")
			result, _, err := runUpgradeCheckCommand(t, oldPath, newPath)
			if err == nil || !strings.Contains(err.Error(), "unknown") {
				t.Fatalf("upgrade check error = %v, want unknown decision", err)
			}
			if result.Decision != upgradecheck.Unknown {
				t.Errorf("Decision = %q, want %q", result.Decision, upgradecheck.Unknown)
			}
			if !slices.Contains(result.MissingEvidence, test.wantMissingEvidence) {
				t.Errorf("MissingEvidence = %q, want %q", result.MissingEvidence, test.wantMissingEvidence)
			}
		})
	}
}

func TestUpgradeCheckParsesCredentialProvidersOnlyAfterAtenet(t *testing.T) {
	tests := []struct {
		name    string
		cfg     config.Config
		step    upgradecheck.Step
		want    bool
		wantErr bool
	}{
		{name: "earlier step", step: upgradecheck.StepAtelet},
		{name: "egress skipped", cfg: config.Config{NoAtenetEgress: true}, step: upgradecheck.StepSandboxConfig},
		{name: "missing provider", step: upgradecheck.StepSandboxConfig, wantErr: true},
		{name: "kubernetes provider", cfg: config.Config{CredentialProviderJSON: `{"name":"k8s.io"}`}, step: upgradecheck.StepSandboxConfig, want: true},
		{name: "injection disabled", cfg: config.Config{CredentialProviderJSON: `{"enabled":false}`}, step: upgradecheck.StepAteSystem},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := upgradeCheckUsesK8sCredentialProvider(&test.cfg, test.step)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, want error %t", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("uses Kubernetes provider = %t, want %t", got, test.want)
			}
		})
	}
}

func TestParseWorkerPool(t *testing.T) {
	for _, test := range []struct {
		value         string
		wantNamespace string
		wantName      string
		wantErr       bool
	}{
		{value: "actors/pool-a", wantNamespace: "actors", wantName: "pool-a"},
		{value: "pool-a", wantErr: true},
		{value: "/pool-a", wantErr: true},
		{value: "actors/", wantErr: true},
		{value: "actors/pool-a/extra", wantErr: true},
	} {
		t.Run(test.value, func(t *testing.T) {
			namespace, name, err := parseWorkerPool(test.value)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, want error %t", err, test.wantErr)
			}
			if namespace != test.wantNamespace || name != test.wantName {
				t.Errorf("pool = %q/%q, want %q/%q", namespace, name, test.wantNamespace, test.wantName)
			}
		})
	}
}

func TestUpgradeCheckWorkerImageFlags(t *testing.T) {
	resetCommandFlags(t, upgradeCheckCmd.Flags())
	previousFrom, previousStep := upgradeFromConfig, upgradeCheckStep
	previousPool, previousImage := upgradeWorkerPool, upgradeWorkerImage
	upgradeFromConfig = "old.yaml"
	t.Cleanup(func() {
		upgradeFromConfig, upgradeCheckStep = previousFrom, previousStep
		upgradeWorkerPool, upgradeWorkerImage = previousPool, previousImage
	})

	for _, test := range []struct {
		name    string
		step    string
		pool    string
		image   string
		wantErr string
	}{
		{name: "no image check", step: "worker-pools"},
		{name: "worker image", step: "worker-pools", pool: "actors/pool-a", image: "worker@sha256:digest"},
		{name: "image without pool", step: "worker-pools", image: "worker@sha256:digest", wantErr: "must be set together"},
		{name: "pool without image", step: "worker-pools", pool: "actors/pool-a", wantErr: "must be set together"},
		{name: "wrong step", step: "apiserver", pool: "actors/pool-a", image: "worker@sha256:digest", wantErr: "require --step worker-pools"},
		{name: "bad pool", step: "worker-pools", pool: "pool-a", image: "worker@sha256:digest", wantErr: "want namespace/name"},
	} {
		t.Run(test.name, func(t *testing.T) {
			upgradeCheckStep, upgradeWorkerPool, upgradeWorkerImage = test.step, test.pool, test.image
			err := upgradeCheckCmd.Args(upgradeCheckCmd, nil)
			if test.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)) {
				t.Errorf("error = %v, want text %q", err, test.wantErr)
			}
		})
	}
}

func runUpgradeCheckCommand(t *testing.T, oldPath, newPath string) (upgradecheck.Result, string, error) {
	t.Helper()

	resetCommandFlags(t, rootCmd.PersistentFlags())
	resetCommandFlags(t, upgradeCheckCmd.Flags())
	previousEnv, previousResolved, previousInputVersion := env, resolved, inputSubstrateVersion
	var out, configReport bytes.Buffer
	rootCmd.SetArgs([]string{
		"upgrade", "check", "--no-dev-env",
		"--from-config", oldPath, "--config", newPath,
		"--step", "podcertificate-controller",
		"--output", "json",
	})
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&out)
	installlog.SetOutput(&configReport)
	t.Cleanup(func() {
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
		installlog.SetOutput(os.Stdout)
		env, resolved, inputSubstrateVersion = previousEnv, previousResolved, previousInputVersion
	})

	err := rootCmd.Execute()
	var result upgradecheck.Result
	if decodeErr := json.Unmarshal(out.Bytes(), &result); decodeErr != nil {
		t.Fatalf("parsing JSON output %q: %v", out.String(), decodeErr)
	}
	return result, configReport.String(), err
}

func TestUpgradeCheckOutputFormatsReportTheSameDecision(t *testing.T) {
	result := upgradecheck.Result{
		Decision:                    upgradecheck.Blocked,
		Source:                      upgradecheck.Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.2.3"},
		Target:                      upgradecheck.Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.4.0"},
		TargetRecordedSourceRelease: "v1.2.3",
		SelectedContext:             "prod",
		Cluster: &upgradecheck.Cluster{
			RequestedStep: upgradecheck.StepWorkerPools,
			WorkerImage: &upgradecheck.WorkerImage{
				WorkerPool: "actors/pool-a", SandboxClass: "gvisor", Image: "worker@sha256:bad", State: "invalid",
			},
		},
		Reasons: []string{"upgrade skips a minor release"},
	}

	var human bytes.Buffer
	if err := renderUpgradeCheck(&human, result, upgradeCheckOutputHuman); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(human.String(), "Decision: blocked") || !strings.Contains(human.String(), result.Reasons[0]) || !strings.Contains(human.String(), "state invalid") {
		t.Errorf("human output = %q", human.String())
	}

	var machine bytes.Buffer
	if err := renderUpgradeCheck(&machine, result, upgradeCheckOutputJSON); err != nil {
		t.Fatal(err)
	}
	var decoded upgradecheck.Result
	if err := json.Unmarshal(machine.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Decision != result.Decision {
		t.Errorf("JSON decision = %q, want %q", decoded.Decision, result.Decision)
	}
	if decoded.Cluster == nil || decoded.Cluster.WorkerImage == nil || decoded.Cluster.WorkerImage.State != "invalid" {
		t.Errorf("JSON worker image = %#v, want invalid", decoded.Cluster)
	}
}

func writeUpgradeCheckRecord(t *testing.T, context string, outcome config.Outcome, sourceRelease, targetRelease string) string {
	t.Helper()
	body := "apiVersion: " + config.FileAPIVersion + "\n" +
		"kind: " + config.FileKind + "\n" +
		"cluster:\n" +
		"  context: " + context + "\n" +
		"  outcome: " + string(outcome) + "\n" +
		"  substrateVersion: " + sourceRelease + "\n" +
		"context: " + context + "\n"
	if targetRelease != "" {
		body += "images:\n" +
			"  repo: registry.example/substrate\n" +
			"  tag: " + targetRelease + "\n"
	}
	path := filepath.Join(t.TempDir(), "install.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}
