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
		Reasons:                     []string{"upgrade skips a minor release"},
	}

	var human bytes.Buffer
	if err := renderUpgradeCheck(&human, result, upgradeCheckOutputHuman); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(human.String(), "Decision: blocked") || !strings.Contains(human.String(), result.Reasons[0]) {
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
