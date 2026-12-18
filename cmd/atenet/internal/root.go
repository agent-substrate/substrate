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

package internal

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/cmd/atenet/internal/router"
	"go.ate.dev/substrate/cmd/atenet/internal/sdsmint"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/version"
)

var (
	previewFlags []string
	previewGates *preview.Gates
)

var rootCmd = &cobra.Command{
	Use:     "atenet",
	Short:   "atenet is a combined daemon for all networking functionality.",
	Long:    `atenet is a combined daemon for all networking functionality.`,
	Version: version.String(),
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		gates, err := preview.New(previewFlags...)
		if err != nil {
			return fmt.Errorf("invalid --preview: %w", err)
		}
		previewGates = gates
		return nil
	},
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func init() {
	rootCmd.PersistentFlags().StringSliceVar(&previewFlags, "preview", nil, "Preview gates to enable.")
	rootCmd.AddCommand(router.NewRouterCmd(func() *preview.Gates { return previewGates }))
	rootCmd.AddCommand(sdsmint.NewSdsmintCmd(func() *preview.Gates { return previewGates }))
}
