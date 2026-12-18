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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"go.ate.dev/substrate/internal/resources"
)

var referencePolicyFlags struct {
	atespace       string
	externalVolume string
	filename       string
	uid            string
	version        int64
}

const referencePolicyManifestHelp = `The manifest is a YAML or JSON ReferencePolicy, as printed by
"kubectl ate get reference-policy -a <atespace> --external-volume <name> -o yaml".
Set either atespaces or allAtespaces:

  atespaces:
  - name: team-b
  - name: team-c`

var getReferencePolicyCmd = &cobra.Command{
	Use:     "reference-policy -a <atespace> --external-volume <name>",
	Aliases: []string{"reference-policies", "referencepolicy", "referencepolicies"},
	Short:   "Get the reference policy of an external volume",
	Args:    noArgs("", "atespace", "external-volume"),
	RunE:    runGetReferencePolicy,
}

var createReferencePolicyCmd = &cobra.Command{
	Use:     "reference-policy -a <atespace> --external-volume <name> -f <manifest>",
	Aliases: []string{"reference-policies", "referencepolicy", "referencepolicies"},
	Short:   "Create a reference policy from a manifest",
	Long:    "Create the reference policy of an external volume.\n\n" + referencePolicyManifestHelp + "\n\nIts metadata may be omitted.",
	Args:    noArgs("", "atespace", "external-volume", "filename"),
	RunE:    runCreateReferencePolicy,
}

var updateReferencePolicyCmd = &cobra.Command{
	Use:     "reference-policy -a <atespace> --external-volume <name> -f <manifest>",
	Aliases: []string{"reference-policies", "referencepolicy", "referencepolicies"},
	Short:   "Replace a reference policy from a manifest",
	Long: "Replace the reference policy of an external volume.\n\n" + referencePolicyManifestHelp + `

Its metadata.uid and metadata.version are required preconditions; the server
rejects the update when they no longer match those of the stored policy.`,
	Args: noArgs("", "atespace", "external-volume", "filename"),
	RunE: runUpdateReferencePolicy,
}

var deleteReferencePolicyCmd = &cobra.Command{
	Use:     "reference-policy -a <atespace> --external-volume <name>",
	Aliases: []string{"reference-policies", "referencepolicy", "referencepolicies"},
	Short:   "Delete the reference policy of an external volume",
	Args:    noArgs("", "atespace", "external-volume"),
	RunE:    runDeleteReferencePolicy,
}

// referencePolicyFromManifest parses a single protojson-shaped YAML or JSON
// document into a ReferencePolicy. Parsing is strict: unknown fields are an
// error.
func referencePolicyFromManifest(data []byte) (*ateapi.ReferencePolicy, error) {
	jsonData, err := manifestToJSON(data)
	if err != nil {
		return nil, err
	}
	policy := &ateapi.ReferencePolicy{}
	if err := protojson.Unmarshal(jsonData, policy); err != nil {
		return nil, fmt.Errorf("invalid ReferencePolicy: %w", err)
	}
	return policy, nil
}

// loadReferencePolicyManifest reads a manifest from filename, or from in when
// filename is "-", parses it, and checks its metadata against atespace.
// Omitted metadata.name and metadata.atespace are filled in.
func loadReferencePolicyManifest(in io.Reader, filename, atespace string) (*ateapi.ReferencePolicy, error) {
	data, err := readFileOrStdin(in, filename)
	if err != nil {
		return nil, err
	}
	policy, err := referencePolicyFromManifest(data)
	if err != nil {
		return nil, fmt.Errorf("failed to parse reference policy manifest %q: %w", filename, err)
	}
	if policy.Metadata == nil {
		policy.Metadata = &ateapi.ResourceMetadata{}
	}
	if policy.Metadata.Name == "" {
		policy.Metadata.Name = resources.SingletonName
	}
	if policy.Metadata.Name != resources.SingletonName {
		return nil, fmt.Errorf("manifest metadata.name %q must be %q", policy.Metadata.Name, resources.SingletonName)
	}
	if policy.Metadata.Atespace == "" {
		policy.Metadata.Atespace = atespace
	}
	if policy.Metadata.Atespace != atespace {
		return nil, fmt.Errorf("manifest metadata.atespace %q does not match --atespace %q", policy.Metadata.Atespace, atespace)
	}
	return policy, nil
}

// referencePolicyClient is the subset of the Control API the reference policy
// commands call.
type referencePolicyClient interface {
	GetExternalVolume(ctx context.Context, req *ateapi.GetExternalVolumeRequest, opts ...grpc.CallOption) (*ateapi.ExternalVolume, error)
	GetExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.GetExternalVolumeReferencePolicyRequest, opts ...grpc.CallOption) (*ateapi.ReferencePolicy, error)
	CreateExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.CreateExternalVolumeReferencePolicyRequest, opts ...grpc.CallOption) (*ateapi.ReferencePolicy, error)
	UpdateExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.UpdateExternalVolumeReferencePolicyRequest, opts ...grpc.CallOption) (*ateapi.ReferencePolicy, error)
	DeleteExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.DeleteExternalVolumeReferencePolicyRequest, opts ...grpc.CallOption) (*ateapi.ReferencePolicy, error)
}

// referencePolicyRunner executes the reference policy commands.
type referencePolicyRunner struct {
	client    referencePolicyClient
	volumeRef resources.ExternalVolumeRef
	outputFmt string
	stdout    io.Writer
	stderr    io.Writer
}

// requireExternalVolume settles a NotFound from a reference policy RPC. The
// server answers NotFound for both a missing volume and a volume without a
// policy, so this reads the volume to tell them apart.
func (r *referencePolicyRunner) requireExternalVolume(ctx context.Context) error {
	if _, err := r.client.GetExternalVolume(ctx, &ateapi.GetExternalVolumeRequest{
		ExternalVolume: r.volumeRef.ToObjectRef(),
	}); err != nil {
		if status.Code(err) == codes.NotFound {
			return fmt.Errorf("external volume %s not found", r.volumeRef)
		}
		return fmt.Errorf("failed to get external volume %s: %w", r.volumeRef, err)
	}
	return nil
}

func (r *referencePolicyRunner) get(ctx context.Context) error {
	policy, err := r.client.GetExternalVolumeReferencePolicy(ctx, &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: r.volumeRef.ToObjectRef(),
		Name:           resources.SingletonName,
	})
	if status.Code(err) == codes.NotFound {
		if err := r.requireExternalVolume(ctx); err != nil {
			return err
		}
		// No policy is a valid state, not a failure: the volume is not shared.
		fmt.Fprintf(r.stderr, "external volume %s has no reference policy\n", r.volumeRef)
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to get reference policy for external volume %s: %w", r.volumeRef, err)
	}
	return printer.PrintReferencePolicyTo(r.stdout, r.volumeRef, policy, r.outputFmt)
}

func (r *referencePolicyRunner) create(ctx context.Context, policy *ateapi.ReferencePolicy) error {
	created, err := r.client.CreateExternalVolumeReferencePolicy(ctx, &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  r.volumeRef.ToObjectRef(),
		ReferencePolicy: policy,
	})
	if status.Code(err) == codes.AlreadyExists {
		return fmt.Errorf(`external volume %s already has a reference policy; change it with "kubectl ate update reference-policy": %w`, r.volumeRef, err)
	}
	if err != nil {
		return fmt.Errorf("failed to create reference policy for external volume %s: %w", r.volumeRef, err)
	}
	return printer.PrintReferencePolicyTo(r.stdout, r.volumeRef, created, r.outputFmt)
}

func (r *referencePolicyRunner) update(ctx context.Context, policy *ateapi.ReferencePolicy) error {
	updated, err := r.client.UpdateExternalVolumeReferencePolicy(ctx, &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  r.volumeRef.ToObjectRef(),
		ReferencePolicy: policy,
	})
	if status.Code(err) == codes.NotFound {
		if err := r.requireExternalVolume(ctx); err != nil {
			return err
		}
		return fmt.Errorf(`external volume %s has no reference policy to update; create it with "kubectl ate create reference-policy"`, r.volumeRef)
	}
	if status.Code(err) == codes.Aborted {
		return fmt.Errorf(`manifest's uid and version preconditions do not match those of the stored reference policy for external volume %s (changed since it was read, or read from another volume); re-run "get reference-policy -o yaml" and reapply the edit: %w`, r.volumeRef, err)
	}
	if err != nil {
		return fmt.Errorf("failed to update reference policy for external volume %s: %w", r.volumeRef, err)
	}
	return printer.PrintReferencePolicyTo(r.stdout, r.volumeRef, updated, r.outputFmt)
}

func (r *referencePolicyRunner) delete(ctx context.Context, options *ateapi.DeleteOptions) error {
	_, err := r.client.DeleteExternalVolumeReferencePolicy(ctx, &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: r.volumeRef.ToObjectRef(),
		Name:           resources.SingletonName,
		Options:        options,
	})
	if status.Code(err) == codes.NotFound {
		if err := r.requireExternalVolume(ctx); err != nil {
			return err
		}
		return fmt.Errorf("external volume %s has no reference policy", r.volumeRef)
	}
	if err != nil {
		return fmt.Errorf("failed to delete reference policy for external volume %s: %w", r.volumeRef, err)
	}
	_, err = fmt.Fprintf(r.stdout, "reference policy for external volume %s deleted\n", r.volumeRef)
	return err
}

func referenceVolumeRefFromFlags() (resources.ExternalVolumeRef, error) {
	if referencePolicyFlags.atespace == "" {
		return resources.ExternalVolumeRef{}, usageErrorf("-a/--atespace is required")
	}
	if referencePolicyFlags.externalVolume == "" {
		return resources.ExternalVolumeRef{}, usageErrorf("--external-volume is required")
	}
	return resources.ExternalVolumeRef{
		Atespace: referencePolicyFlags.atespace,
		Name:     referencePolicyFlags.externalVolume,
	}, nil
}

func newReferencePolicyRunner(cmd *cobra.Command, volumeRef resources.ExternalVolumeRef) (*referencePolicyRunner, func(), error) {
	apiClient, err := newAPIClient(cmd)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to ate-api-server: %w", err)
	}
	return &referencePolicyRunner{
		client:    apiClient,
		volumeRef: volumeRef,
		outputFmt: outputFmt,
		stdout:    cmd.OutOrStdout(),
		stderr:    cmd.ErrOrStderr(),
	}, apiClient.Close, nil
}

func runGetReferencePolicy(cmd *cobra.Command, _ []string) error {
	volumeRef, err := referenceVolumeRefFromFlags()
	if err != nil {
		return err
	}
	runner, closeFn, err := newReferencePolicyRunner(cmd, volumeRef)
	if err != nil {
		return err
	}
	defer closeFn()
	return runner.get(cmd.Context())
}

func runCreateReferencePolicy(cmd *cobra.Command, _ []string) error {
	volumeRef, err := referenceVolumeRefFromFlags()
	if err != nil {
		return err
	}
	policy, err := loadReferencePolicyManifest(cmd.InOrStdin(), referencePolicyFlags.filename, volumeRef.Atespace)
	if err != nil {
		return err
	}
	runner, closeFn, err := newReferencePolicyRunner(cmd, volumeRef)
	if err != nil {
		return err
	}
	defer closeFn()
	return runner.create(cmd.Context(), policy)
}

func runUpdateReferencePolicy(cmd *cobra.Command, _ []string) error {
	volumeRef, err := referenceVolumeRefFromFlags()
	if err != nil {
		return err
	}
	policy, err := loadReferencePolicyManifest(cmd.InOrStdin(), referencePolicyFlags.filename, volumeRef.Atespace)
	if err != nil {
		return err
	}
	// Checked before dialing, so an unusable manifest costs no connection.
	if policy.GetMetadata().GetUid() == "" || policy.GetMetadata().GetVersion() <= 0 {
		return fmt.Errorf(`manifest for external volume %s reference policy lacks the metadata.uid and metadata.version preconditions that "get reference-policy -o yaml" prints`, volumeRef)
	}
	runner, closeFn, err := newReferencePolicyRunner(cmd, volumeRef)
	if err != nil {
		return err
	}
	defer closeFn()
	return runner.update(cmd.Context(), policy)
}

func runDeleteReferencePolicy(cmd *cobra.Command, _ []string) error {
	volumeRef, err := referenceVolumeRefFromFlags()
	if err != nil {
		return err
	}
	options, err := deleteOptionsFromFlags(deleteGuardFlags{
		uidSet:     cmd.Flags().Changed("uid"),
		uid:        referencePolicyFlags.uid,
		versionSet: cmd.Flags().Changed("version"),
		version:    referencePolicyFlags.version,
	})
	if err != nil {
		return wrapUsageError(err)
	}
	runner, closeFn, err := newReferencePolicyRunner(cmd, volumeRef)
	if err != nil {
		return err
	}
	defer closeFn()
	return runner.delete(cmd.Context(), options)
}

func init() {
	for _, c := range []*cobra.Command{getReferencePolicyCmd, createReferencePolicyCmd, updateReferencePolicyCmd, deleteReferencePolicyCmd} {
		c.Flags().StringVarP(&referencePolicyFlags.atespace, "atespace", "a", "", "Atespace of the external volume (required)")
		c.Flags().StringVar(&referencePolicyFlags.externalVolume, "external-volume", "", "Name of the external volume (required)")
	}
	for _, c := range []*cobra.Command{createReferencePolicyCmd, updateReferencePolicyCmd} {
		c.Flags().StringVarP(&referencePolicyFlags.filename, "filename", "f", "", "Manifest file holding one ReferencePolicy; use - for stdin (required)")
	}
	deleteReferencePolicyCmd.Flags().StringVar(&referencePolicyFlags.uid, "uid", "", "Delete only if the policy's metadata.uid matches; from get -o yaml")
	deleteReferencePolicyCmd.Flags().Int64Var(&referencePolicyFlags.version, "version", 0, "Delete only if the policy's metadata.version matches; from get -o yaml")

	getCmd.AddCommand(getReferencePolicyCmd)
	createCmd.AddCommand(createReferencePolicyCmd)
	updateCmd.AddCommand(updateReferencePolicyCmd)
	deleteCmd.AddCommand(deleteReferencePolicyCmd)
}
