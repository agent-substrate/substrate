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

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

var (
	getCSIDriverFilenameFlag    string
	createCSIDriverFilenameFlag string
	updateCSIDriverFilenameFlag string
	deleteCSIDriverGuard        deleteGuardFlags
)

type csiDriverClient interface {
	GetCsiDriver(ctx context.Context, in *ateapi.GetCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
	ListCsiDrivers(ctx context.Context, in *ateapi.ListCsiDriversRequest, opts ...grpc.CallOption) (*ateapi.ListCsiDriversResponse, error)
	CreateCsiDriver(ctx context.Context, in *ateapi.CreateCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
	UpdateCsiDriver(ctx context.Context, in *ateapi.UpdateCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
	DeleteCsiDriver(ctx context.Context, in *ateapi.DeleteCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
}

var getCSIDriversCmd = &cobra.Command{
	Use:     "csi-driver [name ...]",
	Aliases: []string{"csi-drivers"},
	Short:   "List all CSI drivers or get one or more CSI drivers",
	Long:    "List or get CSI drivers.",
	Args:    cobra.ArbitraryArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		names, err := resolveGlobalGetTarget(cmd.InOrStdin(), "csi driver", args, getCSIDriverFilenameFlag)
		if err != nil {
			return err
		}
		apiClient, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer apiClient.Close()
		return runGetCSIDrivers(cmd.Context(), apiClient, cmd.OutOrStdout(), outputFmt, names)
	},
}

var createCSIDriverCmd = &cobra.Command{
	Use:     "csi-driver -f <manifest>",
	Aliases: []string{"csi-drivers"},
	Short:   "Create a CSI driver from a manifest",
	Long:    `Create a CSI driver from a single YAML or JSON manifest holding one ateapi.CsiDriver message in protojson form (as printed by "kubectl ate get csi-driver <name> -o yaml"). CSI drivers are global-scoped.`,
	Args:    noArgs("the CSI driver name comes from the manifest passed to -f/--filename", "filename"),
	RunE: func(cmd *cobra.Command, args []string) error {
		driver, err := loadCSIDriverManifest(cmd.InOrStdin(), createCSIDriverFilenameFlag)
		if err != nil {
			return err
		}
		apiClient, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer apiClient.Close()
		return runCreateCSIDriver(cmd.Context(), apiClient, cmd.OutOrStdout(), outputFmt, driver)
	},
}

var updateCSIDriverCmd = &cobra.Command{
	Use:     "csi-driver -f <manifest>",
	Aliases: []string{"csi-drivers"},
	Short:   "Replace a CSI driver from a manifest",
	Long:    `Replace a CSI driver from a single YAML or JSON manifest holding one ateapi.CsiDriver message in protojson form (as printed by "kubectl ate get csi-driver <name> -o yaml"). Its metadata.uid and metadata.version are required preconditions.`,
	Args:    noArgs("the CSI driver name comes from the manifest passed to -f/--filename", "filename"),
	RunE: func(cmd *cobra.Command, args []string) error {
		driver, err := loadCSIDriverForUpdate(cmd.InOrStdin(), updateCSIDriverFilenameFlag)
		if err != nil {
			return err
		}
		apiClient, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer apiClient.Close()
		return runUpdateCSIDriver(cmd.Context(), apiClient, cmd.OutOrStdout(), outputFmt, driver)
	},
}

var deleteCSIDriverCmd = &cobra.Command{
	Use:     "csi-driver <csi-driver-name>",
	Aliases: []string{"csi-drivers"},
	Short:   "Delete a CSI driver",
	Long:    "Delete a CSI driver. Pass --uid and/or --version to guard the delete against a concurrent replacement.",
	Args:    exactlyOneArg("<csi-driver-name>"),
	RunE: func(cmd *cobra.Command, args []string) error {
		opts, err := deleteOptionsFromFlags(deleteGuardFlags{
			uidSet:     cmd.Flags().Changed("uid"),
			uid:        deleteCSIDriverGuard.uid,
			versionSet: cmd.Flags().Changed("version"),
			version:    deleteCSIDriverGuard.version,
		})
		if err != nil {
			return wrapUsageError(err)
		}
		apiClient, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer apiClient.Close()
		return runDeleteCSIDriver(cmd.Context(), apiClient, cmd.OutOrStdout(), args[0], opts)
	},
}

func runGetCSIDrivers(ctx context.Context, client csiDriverClient, out io.Writer, format string, names []string) error {
	if len(names) > 0 {
		drivers := make([]*ateapi.CsiDriver, 0, len(names))
		for _, name := range names {
			resp, err := client.GetCsiDriver(ctx, &ateapi.GetCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Name: name}})
			if err != nil {
				return fmt.Errorf("failed to get csi driver %q: %w", name, err)
			}
			drivers = append(drivers, resp)
		}
		if len(drivers) == 1 {
			return printer.PrintCSIDriverTo(out, drivers[0], format)
		}
		return printer.PrintCSIDriversTo(out, drivers, format)
	}
	var allDrivers []*ateapi.CsiDriver
	for pageToken := ""; ; {
		resp, err := client.ListCsiDrivers(ctx, &ateapi.ListCsiDriversRequest{Options: &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken}})
		if err != nil {
			return fmt.Errorf("failed to list csi drivers: %w", err)
		}
		allDrivers = append(allDrivers, resp.GetCsiDrivers()...)
		if pageToken = resp.GetNextPageToken(); pageToken == "" {
			break
		}
	}
	return printer.PrintCSIDriversTo(out, allDrivers, format)
}

func runCreateCSIDriver(ctx context.Context, client csiDriverClient, out io.Writer, format string, driver *ateapi.CsiDriver) error {
	resp, err := client.CreateCsiDriver(ctx, &ateapi.CreateCsiDriverRequest{CsiDriver: driver})
	if err != nil {
		return fmt.Errorf("failed to create csi driver: %w", err)
	}
	return printer.PrintCSIDriverTo(out, resp, format)
}

func runUpdateCSIDriver(ctx context.Context, client csiDriverClient, out io.Writer, format string, driver *ateapi.CsiDriver) error {
	resp, err := client.UpdateCsiDriver(ctx, &ateapi.UpdateCsiDriverRequest{CsiDriver: driver})
	if err != nil {
		return fmt.Errorf("failed to update csi driver: %w", err)
	}
	return printer.PrintCSIDriverTo(out, resp, format)
}

func runDeleteCSIDriver(ctx context.Context, client csiDriverClient, out io.Writer, name string, opts *ateapi.DeleteOptions) error {
	if _, err := client.DeleteCsiDriver(ctx, &ateapi.DeleteCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Name: name}, Options: opts}); err != nil {
		return fmt.Errorf("failed to delete csi driver: %w", err)
	}
	fmt.Fprintf(out, "csi driver %q deleted\n", name)
	return nil
}

func loadCSIDriverManifest(in io.Reader, path string) (*ateapi.CsiDriver, error) {
	data, err := readFileOrStdin(in, path)
	if err != nil {
		return nil, err
	}
	jsonData, err := manifestToJSON(data)
	if err != nil {
		return nil, fmt.Errorf("failed to parse csi driver manifest %q: %w", path, err)
	}
	driver := &ateapi.CsiDriver{}
	if err := protojson.Unmarshal(jsonData, driver); err != nil {
		return nil, fmt.Errorf("failed to parse csi driver manifest %q: invalid CsiDriver: %w", path, err)
	}
	if got := driver.GetMetadata().GetAtespace(); got != "" {
		return nil, fmt.Errorf("csi driver is global-scoped: metadata.atespace must be empty (got %q)", got)
	}
	if driver.GetMetadata().GetName() == "" {
		return nil, fmt.Errorf("failed to parse csi driver manifest %q: metadata.name is required", path)
	}
	return driver, nil
}

func loadCSIDriverForUpdate(in io.Reader, path string) (*ateapi.CsiDriver, error) {
	driver, err := loadCSIDriverManifest(in, path)
	if err != nil {
		return nil, err
	}
	if driver.GetMetadata().GetUid() == "" || driver.GetMetadata().GetVersion() < 1 {
		name := driver.GetMetadata().GetName()
		return nil, fmt.Errorf(`manifest for csi driver %q lacks the metadata.uid and metadata.version preconditions that "kubectl ate get csi-driver %s -o yaml" prints`, name, name)
	}
	return driver, nil
}

func init() {
	getCSIDriversCmd.Flags().StringVarP(&getCSIDriverFilenameFlag, "filename", "f", "", "manifest file identifying the csi-driver to get, or - for stdin")
	getCmd.AddCommand(getCSIDriversCmd)

	createCSIDriverCmd.Flags().StringVarP(&createCSIDriverFilenameFlag, "filename", "f", "", "manifest file holding a single JSON or YAML csi-driver document, or - for stdin")
	createCmd.AddCommand(createCSIDriverCmd)

	updateCSIDriverCmd.Flags().StringVarP(&updateCSIDriverFilenameFlag, "filename", "f", "", "manifest file holding a single JSON or YAML csi-driver document, or - for stdin")
	updateCmd.AddCommand(updateCSIDriverCmd)

	deleteCSIDriverCmd.Flags().StringVar(&deleteCSIDriverGuard.uid, "uid", "", "require the CSI driver to have this UID before deleting")
	deleteCSIDriverCmd.Flags().Int64Var(&deleteCSIDriverGuard.version, "version", 0, "require the CSI driver to be at this version before deleting")
	deleteCmd.AddCommand(deleteCSIDriverCmd)
}
