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

	"github.com/spf13/cobra"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/upgradecheck"
)

const (
	upgradeCheckOutputHuman = "human"
	upgradeCheckOutputJSON  = "json"
)

var (
	upgradeFromConfig  string
	upgradeCheckOutput = upgradeCheckOutputHuman
)

var upgradeCmd = &cobra.Command{
	Use:   "upgrade",
	Short: "Check an Agent Substrate upgrade",
}

var upgradeCheckCmd = &cobra.Command{
	Annotations: map[string]string{
		clusterAnnotation: "no",
		reportAnnotation:  "no",
	},
	Use:   "check",
	Short: "Check configuration records before starting an upgrade",
	Long: `Check whether two configuration records describe a supported upgrade.

The check reads only local files and kubeconfig. It does not contact the
cluster. Pass the unchanged installation record with --from-config and the
copy prepared for the target release with --config.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.NoArgs(cmd, args); err != nil {
			return err
		}
		if upgradeFromConfig == "" {
			return fmt.Errorf("--from-config is required")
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
		if err := renderUpgradeCheck(cmd.OutOrStdout(), result, upgradeCheckOutput); err != nil {
			return err
		}
		if result.Decision != upgradecheck.Ready {
			return fmt.Errorf("upgrade check is %s", result.Decision)
		}
		return nil
	},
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
	upgradeCheckCmd.Flags().StringVarP(&upgradeCheckOutput, "output", "o", upgradeCheckOutputHuman, "Output format: human or json")
}
