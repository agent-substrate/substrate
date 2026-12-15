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
	"fmt"

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
)

var (
	getExternalVolumeAtespaceFlag     string
	getExternalVolumeAllAtespacesFlag bool
	getExternalVolumeFilenameFlag     string
)

var getExternalVolumesCmd = &cobra.Command{
	Use:     "external-volume [volume-name ...]",
	Aliases: []string{"external-volumes", "externalvolume", "externalvolumes"},
	Short:   "List or get external volumes",
	Args:    cobra.ArbitraryArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		atespace, names, err := resolveAtespaceScopedGetTarget(
			cmd.InOrStdin(),
			"external volumes",
			args,
			getExternalVolumeAtespaceFlag,
			getExternalVolumeAllAtespacesFlag,
			getExternalVolumeFilenameFlag,
		)
		if err != nil {
			return err
		}

		ctx := cmd.Context()
		client, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer client.Close()

		if len(names) > 0 {
			volumes := make([]*ateapi.ExternalVolume, 0, len(names))
			for _, name := range names {
				volume, err := client.GetExternalVolume(ctx, &ateapi.GetExternalVolumeRequest{
					ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: name},
				})
				if err != nil {
					return fmt.Errorf("failed to get external volume %q: %w", name, err)
				}
				volumes = append(volumes, volume)
			}
			if len(volumes) == 1 {
				return printer.PrintExternalVolumeTo(cmd.OutOrStdout(), volumes[0], outputFmt)
			}
			return printer.PrintExternalVolumesTo(cmd.OutOrStdout(), volumes, outputFmt)
		}

		var volumes []*ateapi.ExternalVolume
		pageToken := ""
		for {
			resp, err := client.ListExternalVolumes(ctx, &ateapi.ListExternalVolumesRequest{
				Atespace: atespace,
				Options:  &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken},
			})
			if err != nil {
				return fmt.Errorf("failed to list external volumes: %w", err)
			}
			volumes = append(volumes, resp.GetExternalVolumes()...)
			pageToken = resp.GetNextPageToken()
			if pageToken == "" {
				break
			}
		}
		return printer.PrintExternalVolumesTo(cmd.OutOrStdout(), volumes, outputFmt)
	},
}

func init() {
	getExternalVolumesCmd.Flags().StringVarP(&getExternalVolumeAtespaceFlag, "atespace", "a", "", "get external volumes in a specific atespace (mutually exclusive with --all-atespaces)")
	getExternalVolumesCmd.Flags().BoolVarP(&getExternalVolumeAllAtespacesFlag, "all-atespaces", "A", false, "get external volumes across all atespaces (mutually exclusive with --atespace)")
	getExternalVolumesCmd.Flags().StringVarP(&getExternalVolumeFilenameFlag, "filename", "f", "", "manifest file identifying the external volume to get, or - for stdin")
	getCmd.AddCommand(getExternalVolumesCmd)
}
