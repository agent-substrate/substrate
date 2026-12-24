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
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/cmd/ate-setup/internal/steps"
	"go.ate.dev/substrate/cmd/ate-setup/internal/upgradecheck"
)

const (
	upgradeCheckOutputHuman = "human"
	upgradeCheckOutputJSON  = "json"
)

var (
	upgradeFromConfig  string
	upgradeCheckOutput = upgradeCheckOutputHuman
	upgradeCheckStep   string
	upgradeWorkerPool  string
	upgradeWorkerImage string
)

var upgradeCmd = &cobra.Command{
	Use:   "upgrade",
	Short: "Check an Agent Substrate upgrade",
}

var upgradeCheckCmd = &cobra.Command{
	Annotations: map[string]string{
		deferredClusterAnnotation: "yes",
		reportAnnotation:          "no",
	},
	Use:   "check",
	Short: "Check a manual upgrade step",
	Long: `Check whether a manual upgrade step is safe to start.

The check compares the records and selected context first. It then reads the
Kubernetes workloads that must finish before --step. It makes no cluster
changes.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.NoArgs(cmd, args); err != nil {
			return err
		}
		if upgradeFromConfig == "" {
			return fmt.Errorf("--from-config is required")
		}
		if upgradeCheckStep == "" {
			return fmt.Errorf("--step is required")
		}
		step, err := upgradecheck.ParseStep(upgradeCheckStep)
		if err != nil {
			return err
		}
		if (upgradeWorkerPool == "") != (upgradeWorkerImage == "") {
			return fmt.Errorf("--worker-pool and --worker-image must be set together")
		}
		if upgradeWorkerPool != "" {
			if step != upgradecheck.StepWorkerPools {
				return fmt.Errorf("--worker-pool and --worker-image require --step worker-pools")
			}
			if _, _, err := parseWorkerPool(upgradeWorkerPool); err != nil {
				return err
			}
		}
		switch upgradeCheckOutput {
		case upgradeCheckOutputHuman, upgradeCheckOutputJSON:
			return nil
		default:
			return fmt.Errorf("unknown output %q (valid options: human, json)", upgradeCheckOutput)
		}
	},
	RunE: func(cmd *cobra.Command, _ []string) error {
		source, err := config.ParseFile(upgradeFromConfig)
		if err != nil {
			return err
		}

		targetRelease := env.SubstrateVersion()
		if env.Cfg.Images.IsPrebuilt() {
			targetRelease = env.Cfg.Images.TagWithoutDigest()
		}
		result := upgradecheck.Check(upgradecheck.Input{
			Source: upgradecheck.Endpoint{
				Context: source.Context,
				Outcome: string(source.Outcome),
				Release: source.SubstrateVersion,
			},
			Target: upgradecheck.Endpoint{
				Context: env.Cfg.RecordedContext,
				Outcome: string(env.Cfg.RecordedOutcome),
				Release: targetRelease,
			},
			TargetRecordedSourceRelease: env.Cfg.RecordedSubstrateVersion,
			SelectedContext:             env.Cfg.Resolved().ClusterKey(),
		})
		step, _ := upgradecheck.ParseStep(upgradeCheckStep)
		cluster := upgradecheck.Cluster{RequestedStep: step}
		if result.Decision == upgradecheck.Ready {
			if step != upgradecheck.StepPodCertificateController {
				if err := env.Cfg.EnsureClusterCredentials(cmd.Context()); err != nil {
					cluster.MissingEvidence = append(cluster.MissingEvidence, "cluster credentials: "+err.Error())
				} else {
					client, err := kube.New(env.Cfg.Kubeconfig, env.Cfg.Context)
					if err != nil {
						cluster.MissingEvidence = append(cluster.MissingEvidence, "cluster client: "+err.Error())
					} else {
						useK8sProvider, err := upgradeCheckUsesK8sCredentialProvider(env.Cfg, step)
						if err != nil {
							cluster.MissingEvidence = append(cluster.MissingEvidence, "credential provider configuration: "+err.Error())
						} else {
							cluster = upgradecheck.ObserveCluster(cmd.Context(), client.Typed, client.Dynamic, upgradecheck.ClusterOptions{
								Step:                     step,
								Namespace:                env.Namespace(),
								PodCertificateNamespace:  steps.NamespacePodCert,
								ImageRepo:                env.Cfg.Images.Repo,
								SourceRelease:            source.SubstrateVersion,
								TargetRelease:            targetRelease,
								TrustBundleNames:         steps.PodCertificateTrustBundleNames(),
								SkipAtenetRouter:         env.Cfg.NoAtenetRouter,
								SkipAtenetEgress:         env.Cfg.NoAtenetEgress,
								UseK8sCredentialProvider: useK8sProvider,
							})
							if upgradeWorkerImage != "" {
								namespace, poolName, _ := parseWorkerPool(upgradeWorkerPool)
								upgradecheck.ObserveWorkerImage(cmd.Context(), client.Dynamic, namespace, poolName, upgradeWorkerImage, &cluster)
							}
						}
					}
				}
			}
		}
		result = upgradecheck.CheckCluster(result, cluster)
		if err := renderUpgradeCheck(cmd.OutOrStdout(), result, upgradeCheckOutput); err != nil {
			return err
		}
		if result.Decision != upgradecheck.Ready {
			return fmt.Errorf("upgrade check is %s", result.Decision)
		}
		return nil
	},
}

func parseWorkerPool(value string) (string, string, error) {
	namespace, name, found := strings.Cut(value, "/")
	if !found || namespace == "" || name == "" || strings.ContainsRune(name, '/') {
		return "", "", fmt.Errorf("invalid --worker-pool %q (want namespace/name)", value)
	}
	return namespace, name, nil
}

func upgradeCheckUsesK8sCredentialProvider(cfg *config.Config, step upgradecheck.Step) (bool, error) {
	if cfg.NoAtenetEgress || (step != upgradecheck.StepSandboxConfig && step != upgradecheck.StepAteSystem) {
		return false, nil
	}
	providers, err := cfg.CredentialProviders()
	return config.HasKubernetesProvider(providers), err
}

func renderUpgradeCheck(w io.Writer, result upgradecheck.Result, output string) error {
	if output == upgradeCheckOutputJSON {
		return json.NewEncoder(w).Encode(result)
	}
	if _, err := fmt.Fprintf(w, "Decision: %s\n", result.Decision); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Source: context %q, outcome %s, release %s\n", result.Source.Context, result.Source.Outcome, result.Source.Release); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Target: context %q, outcome %s, release %s\n", result.Target.Context, result.Target.Outcome, result.Target.Release); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Target record source release: %s\n", result.TargetRecordedSourceRelease); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Selected context: %q\n", result.SelectedContext); err != nil {
		return err
	}
	if result.Cluster != nil {
		if _, err := fmt.Fprintf(w, "Requested step: %s\n", result.Cluster.RequestedStep); err != nil {
			return err
		}
		for _, workload := range result.Cluster.Prerequisites {
			if _, err := fmt.Fprintf(w, "- %s %s/%s: version %s, rollout %s", workload.Kind, workload.Namespace, workload.Name, workload.Version, workload.Rollout); err != nil {
				return err
			}
			if workload.Paused {
				if _, err := fmt.Fprint(w, ", paused"); err != nil {
					return err
				}
			}
			if workload.Image != "" {
				if _, err := fmt.Fprintf(w, ", image %s", workload.Image); err != nil {
					return err
				}
			}
			if workload.Detail != "" {
				if _, err := fmt.Fprintf(w, ", %s", workload.Detail); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintln(w); err != nil {
				return err
			}
		}
		if image := result.Cluster.WorkerImage; image != nil {
			if _, err := fmt.Fprintf(w, "Proposed worker image: pool %s, class %s, state %s, image %s", image.WorkerPool, image.SandboxClass, image.State, image.Image); err != nil {
				return err
			}
			if image.Digest != "" {
				if _, err := fmt.Fprintf(w, ", digest %s", image.Digest); err != nil {
					return err
				}
			}
			if image.Detail != "" {
				if _, err := fmt.Fprintf(w, ", %s", image.Detail); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintln(w); err != nil {
				return err
			}
		}
	}
	if result.NextStep != "" {
		if _, err := fmt.Fprintf(w, "Next step: %s\n", result.NextStep); err != nil {
			return err
		}
	}
	if len(result.Reasons) > 0 {
		if _, err := fmt.Fprintln(w, "Reasons:"); err != nil {
			return err
		}
		for _, reason := range result.Reasons {
			if _, err := fmt.Fprintf(w, "- %s\n", reason); err != nil {
				return err
			}
		}
	}
	if len(result.MissingEvidence) > 0 {
		if _, err := fmt.Fprintln(w, "Missing evidence:"); err != nil {
			return err
		}
		for _, missing := range result.MissingEvidence {
			if _, err := fmt.Fprintf(w, "- %s\n", missing); err != nil {
				return err
			}
		}
	}
	return nil
}

func init() {
	rootCmd.AddCommand(upgradeCmd)
	upgradeCmd.AddCommand(upgradeCheckCmd)
	upgradeCheckCmd.Flags().StringVar(&upgradeFromConfig, "from-config", "", "Path to the unchanged source installation record")
	upgradeCheckCmd.Flags().StringVar(&upgradeCheckStep, "step", "", "Manual upgrade step to check")
	upgradeCheckCmd.Flags().StringVar(&upgradeWorkerPool, "worker-pool", "", "WorkerPool to check as namespace/name")
	upgradeCheckCmd.Flags().StringVar(&upgradeWorkerImage, "worker-image", "", "Proposed digest-pinned worker image")
	upgradeCheckCmd.Flags().StringVarP(&upgradeCheckOutput, "output", "o", upgradeCheckOutputHuman, "Output format: human or json")
}
