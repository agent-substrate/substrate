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

package printer

import (
	"cmp"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

// PrintReferencePolicyTo prints a reference policy. json and yaml emit the
// bare ReferencePolicy so output round-trips into update -f.
func PrintReferencePolicyTo(out io.Writer, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy, format string) error {
	switch format {
	case "json", "yaml":
		return printProto(out, policy, format)
	case "table":
		w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
		fmt.Fprintln(w, "ATESPACE\tEXTERNAL VOLUME\tALL ATESPACES\tATESPACES")
		names := make([]string, 0, len(policy.GetAtespaces()))
		for _, ref := range policy.GetAtespaces() {
			names = append(names, ref.GetName())
		}
		atespaces := "<none>"
		if len(names) > 0 {
			atespaces = strings.Join(names, ",")
		}
		fmt.Fprintf(w, "%s\t%s\t%t\t%s\n", volumeRef.Atespace, volumeRef.Name, policy.GetAllAtespaces(), atespaces)
		return w.Flush()
	default:
		return fmt.Errorf("unsupported format %q", format)
	}
}

// PrintUsableExternalVolumesTo prints the external volume references returned
// by ListUsableExternalVolumes.
func PrintUsableExternalVolumesTo(out io.Writer, volumes []*ateapi.ListUsableExternalVolumesResponse_ExternalVolume, format string) error {
	sorted := slices.Clone(volumes)
	slices.SortFunc(sorted, func(a, b *ateapi.ListUsableExternalVolumesResponse_ExternalVolume) int {
		if c := cmp.Compare(a.GetExternalVolume().GetAtespace(), b.GetExternalVolume().GetAtespace()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetExternalVolume().GetName(), b.GetExternalVolume().GetName())
	})
	switch format {
	case "json", "yaml":
		return printProto(out, &ateapi.ListUsableExternalVolumesResponse{ExternalVolumes: sorted}, format)
	case "table":
		w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
		fmt.Fprintln(w, "ATESPACE\tNAME")
		for _, entry := range sorted {
			ref := entry.GetExternalVolume()
			fmt.Fprintf(w, "%s\t%s\n", ref.GetAtespace(), ref.GetName())
		}
		return w.Flush()
	default:
		return fmt.Errorf("unsupported format %q", format)
	}
}
