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
	"github.com/spf13/cobra"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/steps"
)

var deployCmd = &cobra.Command{
	Annotations: map[string]string{recordAnnotation: "yes"},
	Use:         "deploy",
	Short:       "Deploy Agent Substrate components",
}

// Command paths the deploy subcommands bind their flags to.
const (
	deployAteSystemPath     = "deploy ate-system"
	deploySandboxConfigPath = "deploy sandboxconfig"
)

// deployOptions reads the settings deploy ate-system owns.
//
// It validates here rather than through steps.DeployOptions.Validate because
// only here is the channel that supplied the value known. `setup csi` takes
// its driver as a positional argument and keeps the plain message, which is
// correct for an argument: there is no channel to name.
func deployOptions() (steps.DeployOptions, error) {
	r := env.Cfg.Resolved()
	opts := steps.DeployOptions{
		SetupCSI: r.String("csi.setup"),
	}
	if err := steps.ValidateCSIDriver(opts.SetupCSI); err != nil {
		v, _ := r.Value("csi.setup")
		return opts, &config.InvalidError{Value: v, Want: "nfs, hostpath, both or none"}
	}
	classes, err := sandboxClassesOption()
	if err != nil {
		return opts, err
	}
	opts.SandboxClasses = classes
	return opts, nil
}

func sandboxClassesOption() (string, error) {
	r := env.Cfg.Resolved()
	classes := r.String("sandboxClasses")
	if err := steps.ValidateSandboxClasses(classes); err != nil {
		v, _ := r.Value("sandboxClasses")
		return "", &config.InvalidError{Value: v, Want: "gvisor, microvm or gvisor,microvm"}
	}
	return classes, nil
}

func validateSandboxClassesFlag(cmd *cobra.Command) error {
	if !cmd.Flags().Changed("sandbox-classes") {
		return nil
	}
	classes, err := cmd.Flags().GetString("sandbox-classes")
	if err != nil {
		return err
	}
	return steps.ValidateSandboxClasses(classes)
}

var deployAteSystemCmd = &cobra.Command{
	Use:   "ate-system",
	Short: "Deploy the core system: CRDs, RBAC, store, apiserver, controller, atenet, and atelet",
	Long: `Deploy the whole Agent Substrate control plane.

This installs the CRDs and RBAC, the podcertificate controller and the secrets
it signs, PostgreSQL, ate-api-server, ate-idp-server, ate-controller, the atenet
dataplane, the default gVisor and microVM SandboxConfigs (staging the microVM
guest assets to the cluster object store), and the atelet DaemonSet, then waits
for each to roll out.

When microvm is in --sandbox-classes (the default is gvisor,microvm), ate-setup
downloads the Kata and Cloud Hypervisor release assets from GitHub and uploads
them to the asset bucket (in-cluster rustfs on Kind, or gs://<bucket>-assets via
gcloud on GKE). Pass --sandbox-classes=gvisor on gVisor-only clusters to skip
this step.

The bundled PostgreSQL StatefulSet is skipped when
ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING or the ATE_API_POSTGRES_CLOUDSQL_* variables
select an external database.

Shape the install with the global --atenet-dataplane, --cluster-size,
--cordon-system-infra-components, and --fake-data-plane flags.`,
	// Args runs before the root command loads the configuration, so only the
	// flag is readable here. Checking it keeps an unusable value from costing
	// a credential fetch, which is the common case; a value arriving from the
	// environment or a configuration file is checked in RunE instead, where
	// the resolved settings exist.
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.NoArgs(cmd, args); err != nil {
			return err
		}
		if err := validateSandboxClassesFlag(cmd); err != nil {
			return err
		}
		if !cmd.Flags().Changed("setup-csi") {
			return nil
		}
		driver, err := cmd.Flags().GetString("setup-csi")
		if err != nil {
			return err
		}
		return steps.ValidateCSIDriver(driver)
	},
	RunE: func(cmd *cobra.Command, _ []string) error {
		opts, err := deployOptions()
		if err != nil {
			return err
		}
		return env.DeployAteSystem(cmd.Context(), opts)
	},
}

var deployAteletCmd = &cobra.Command{
	Use:   "atelet",
	Short: "Deploy the atelet DaemonSet only",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployAtelet(cmd.Context())
	},
}

var deployAPIServerCmd = &cobra.Command{
	Use:     "apiserver",
	Aliases: []string{"ate-apiserver"},
	Short:   "Deploy ate-api-server and ate-idp-server",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployAteAPIServer(cmd.Context())
	},
}

var deployControllerCmd = &cobra.Command{
	Use:     "ate-controller",
	Aliases: []string{"controller"},
	Short:   "Deploy ate-controller only, with the CRDs it serves",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployAteController(cmd.Context())
	},
}

var deployAtenetCmd = &cobra.Command{
	Use:   "atenet",
	Short: "Deploy the atenet dataplane only: router and egress",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployAtenet(cmd.Context())
	},
}

var deployPodCertControllerCmd = &cobra.Command{
	Use:     "podcertificate-controller",
	Aliases: []string{"podcert"},
	Short:   "Deploy podcertificate-controller only",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployPodCertificateController(cmd.Context())
	},
}

var deploySandboxConfigCmd = &cobra.Command{
	Use:   "sandboxconfig",
	Short: "Deploy the SandboxConfig admission policy and the default gVisor and microVM SandboxConfigs only",
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.NoArgs(cmd, args); err != nil {
			return err
		}
		return validateSandboxClassesFlag(cmd)
	},
	RunE: func(cmd *cobra.Command, _ []string) error {
		classes, err := sandboxClassesOption()
		if err != nil {
			return err
		}
		return env.DeploySandboxConfig(cmd.Context(), classes)
	},
}

var deployMicroVMAssetsCmd = &cobra.Command{
	Use:   "microvm-assets",
	Short: "Upload the microVM guest assets to the asset bucket, without applying objects",
	Long: `Assemble, verify and upload the microVM guest assets: cloud-hypervisor,
virtiofsd, the guest kernel and the guest image.

On Kind, it uploads the assets for the host architecture to the in-cluster
rustfs bucket (--storage-bucket-name, default ate-snapshots). On other
clusters, it uploads the amd64 and arm64 assets to gs://<bucket>-assets. The
object keys are microvm-assets/<arch>/<sha256>.

This command applies no Kubernetes objects. Use it when the Helm chart owns
the microvm SandboxConfig. Use the ate-setup checkout at the same release as
the chart: the digests come from
manifests/ate-install/sandboxconfig-microvm.yaml.tmpl.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployMicroVMAssets(cmd.Context())
	},
}

var deployPostgresCmd = &cobra.Command{
	Use:   "postgres",
	Short: "Deploy the single-replica PostgreSQL StatefulSet",
	Long: `Deploy the experimental single-replica PostgreSQL StatefulSet on its own.

"deploy ate-system" already brings PostgreSQL up, unless
ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING or the ATE_API_POSTGRES_CLOUDSQL_* variables
select an external database; this subcommand is for bringing the StatefulSet up
by itself.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		return env.DeployPostgres(cmd.Context())
	},
}

func init() {
	rootCmd.AddCommand(deployCmd)
	deployCmd.AddCommand(
		deployAteSystemCmd,
		deployAteletCmd,
		deployAPIServerCmd,
		deployControllerCmd,
		deployAtenetCmd,
		deployPodCertControllerCmd,
		deploySandboxConfigCmd,
		deployMicroVMAssetsCmd,
		deployPostgresCmd,
	)

	config.RegisterCommand(
		config.Setting{
			Key: "csi.setup", Env: "SETUP_CSI", Flag: "setup-csi",
			Kind: config.KindString, Default: "none",
			Commands: []string{deployAteSystemPath},
			Usage:    "Also install CSI driver (nfs, hostpath, both, none; default: none)",
		},
		config.Setting{
			Key: "sandboxClasses", Env: "ATE_INSTALL_SANDBOX_CLASSES", Flag: "sandbox-classes",
			Kind: config.KindString, Default: steps.DefaultSandboxClasses,
			Commands: []string{deployAteSystemPath, deploySandboxConfigPath},
			Usage:    "Default SandboxConfigs to install (comma-separated: gvisor, microvm; default: gvisor,microvm)",
		},
	)
	config.BindCommandFlags(deployAteSystemPath, deployAteSystemCmd.Flags())
	config.BindCommandFlags(deploySandboxConfigPath, deploySandboxConfigCmd.Flags())
	deployAteSystemCmd.Flags().Lookup("setup-csi").NoOptDefVal = "none"
}
