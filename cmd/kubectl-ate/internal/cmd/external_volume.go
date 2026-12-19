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
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
)

var (
	getExternalVolumeAtespaceFlag     string
	getExternalVolumeAllAtespacesFlag bool
	getExternalVolumeUsableByFlag     string
)

type externalVolumeClient interface {
	GetExternalVolume(ctx context.Context, in *ateapi.GetExternalVolumeRequest, opts ...grpc.CallOption) (*ateapi.ExternalVolume, error)
	ListExternalVolumes(ctx context.Context, in *ateapi.ListExternalVolumesRequest, opts ...grpc.CallOption) (*ateapi.ListExternalVolumesResponse, error)
	ListUsableExternalVolumes(ctx context.Context, in *ateapi.ListUsableExternalVolumesRequest, opts ...grpc.CallOption) (*ateapi.ListUsableExternalVolumesResponse, error)
}

func validateGetExternalVolumeFlags(args []string, atespace string, allAtespaces, usableBySet bool, usableBy string) error {
	if usableBySet || usableBy != "" {
		if strings.TrimSpace(usableBy) == "" {
			return usageErrorf("--usable-by must not be empty")
		}
		if len(args) > 0 {
			return usageErrorf("--usable-by cannot be used when getting external volumes by name")
		}
		if atespace != "" || allAtespaces {
			return usageErrorf("--usable-by is mutually exclusive with -a/--atespace and -A/--all-atespaces")
		}
		return nil
	}
	return validateAtespaceFlags("external volumes", args, atespace, allAtespaces)
}

func runGetExternalVolumes(ctx context.Context, client externalVolumeClient, out io.Writer, format, atespace, usableBy string, args []string) error {
	if usableBy != "" {
		var volumes []*ateapi.ListUsableExternalVolumesResponse_ExternalVolume
		pageToken := ""
		for {
			resp, err := client.ListUsableExternalVolumes(ctx, &ateapi.ListUsableExternalVolumesRequest{
				Atespace: &ateapi.ObjectRef{Name: usableBy},
				Options:  &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken},
			})
			if err != nil {
				return fmt.Errorf("failed to list external volumes usable by %q: %w", usableBy, err)
			}
			volumes = append(volumes, resp.GetExternalVolumes()...)
			pageToken = resp.GetNextPageToken()
			if pageToken == "" {
				break
			}
		}
		return printer.PrintUsableExternalVolumesTo(out, volumes, format)
	}

	if len(args) > 0 {
		volumes := make([]*ateapi.ExternalVolume, 0, len(args))
		for _, name := range args {
			volume, err := client.GetExternalVolume(ctx, &ateapi.GetExternalVolumeRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: name},
			})
			if err != nil {
				return fmt.Errorf("failed to get external volume %q: %w", name, err)
			}
			volumes = append(volumes, volume)
		}
		if len(volumes) == 1 {
			return printer.PrintExternalVolumeTo(out, volumes[0], format)
		}
		return printer.PrintExternalVolumesTo(out, volumes, format)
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
	return printer.PrintExternalVolumesTo(out, volumes, format)
}

var getExternalVolumesCmd = &cobra.Command{
	Use:     "external-volume [volume-name ...]",
	Aliases: []string{"external-volumes", "externalvolume", "externalvolumes"},
	Short:   "List or get external volumes",
	Args:    cobra.ArbitraryArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := validateGetExternalVolumeFlags(args, getExternalVolumeAtespaceFlag, getExternalVolumeAllAtespacesFlag, cmd.Flags().Changed("usable-by"), getExternalVolumeUsableByFlag); err != nil {
			return err
		}

		client, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer client.Close()

		return runGetExternalVolumes(cmd.Context(), client, cmd.OutOrStdout(), outputFmt, getExternalVolumeAtespaceFlag, getExternalVolumeUsableByFlag, args)
	},
}

func init() {
	getExternalVolumesCmd.Flags().StringVarP(&getExternalVolumeAtespaceFlag, "atespace", "a", "", "get external volumes in a specific atespace (mutually exclusive with --all-atespaces and --usable-by)")
	getExternalVolumesCmd.Flags().BoolVarP(&getExternalVolumeAllAtespacesFlag, "all-atespaces", "A", false, "get external volumes across all atespaces (mutually exclusive with --atespace and --usable-by)")
	getExternalVolumesCmd.Flags().StringVar(&getExternalVolumeUsableByFlag, "usable-by", "", "list external volumes usable by an atespace (mutually exclusive with --atespace and --all-atespaces)")
	getCmd.AddCommand(getExternalVolumesCmd)
}
