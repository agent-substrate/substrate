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

package e2e

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"go.ate.dev/substrate/internal/preview"

	"github.com/spf13/pflag"
)

// previewFlag lists the preview gates the install under test enabled, in the
// same syntax as ate-setup's ATE_PREVIEW: comma- or space-separated gate
// names, or "ALL" for all of them. Empty means none.
var previewFlag string

// installGates are the preview gates the install under test enabled, set by
// initPreview.
var installGates *preview.Gates

// previewRequired reports whether --preview must be passed. A lane that
// forgets it would otherwise skip every preview test and still pass, so CI
// must declare its preview mode, even if only as empty.
func previewRequired() bool {
	return os.Getenv("CI") == "true"
}

// previewGates returns the gates in value. set reports whether --preview was
// passed at all.
func previewGates(value string, set bool) ([]string, error) {
	if !set && previewRequired() {
		return nil, fmt.Errorf("--preview must be passed in CI (empty for no preview gates)")
	}
	return strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	}), nil
}

// initPreview sets installGates from --preview.
func initPreview() error {
	values, err := previewGates(previewFlag, pflag.CommandLine.Changed("preview"))
	if err != nil {
		return err
	}
	gates, err := preview.New(values...)
	if err != nil {
		return fmt.Errorf("--preview: %w", err)
	}
	installGates = gates
	return nil
}

func mustInstallGates() *preview.Gates {
	if installGates == nil {
		panic("installGates not initialized. RunTestMain must be used to initialize preview gates.")
	}
	return installGates
}

// PreviewDialOptions returns the options for an ATE API client to opt in to
// preview features, if the install under test enabled any.
func PreviewDialOptions() []grpc.DialOption {
	if len(mustInstallGates().Enabled()) > 0 {
		return preview.DialOptionsWithOptIn()
	}
	return nil
}

func previewDialOptions() []grpc.DialOption {
	return PreviewDialOptions()
}

// SnapshotLocation returns gs://$BUCKET_NAME/prefix/ when the install under
// test enabled the PerTemplateSnapshotLocation gate, and "" otherwise. Tests
// set it as a template's storageLocation, which the API rejects without the
// gate, so the gate-off lane stores snapshots under --snapshot-location.
func SnapshotLocation(t testing.TB, prefix string) string {
	t.Helper()
	return snapshotLocation(t, mustInstallGates(), prefix)
}

func snapshotLocation(t testing.TB, gates *preview.Gates, prefix string) string {
	t.Helper()
	if !gates.IsEnabled(preview.GatePerTemplateSnapshotLocation) {
		return ""
	}
	env, err := CheckEnv("BUCKET_NAME")
	if err != nil {
		t.Fatalf("CheckEnv: %v", err)
	}
	return "gs://" + env["BUCKET_NAME"] + "/" + prefix + "/"
}

// RequirePreview skips t unless the install under test enabled gate. Tests of
// a preview feature call it first, so a run without the gate skips them.
func RequirePreview(t testing.TB, gate preview.Gate) {
	t.Helper()
	if !PreviewEnabled(gate) {
		t.Skipf("preview gate %q is not enabled (pass --preview)", gate)
	}
}

// RequireIngressCache skips t unless the router under test caches ingress
// routing: the IngressCache preview gate is on and the dataplane implements it.
func RequireIngressCache(t testing.TB) {
	t.Helper()
	RequirePreview(t, preview.GateIngressCache)
	if !CurrentAtenetDataplane().SupportsIngressCache() {
		t.Skipf("the %s dataplane does not implement the %q preview gate", os.Getenv(AtenetDataplaneEnv), preview.GateIngressCache)
	}
}

// PreviewEnabled reports whether the install under test enabled gate.
func PreviewEnabled(gate preview.Gate) bool {
	return mustInstallGates().IsEnabled(gate)
}
