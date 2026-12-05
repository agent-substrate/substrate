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
	"net"
	"slices"
	"strconv"
	"text/tabwriter"

	"go.ate.dev/substrate/api/ateapi/v1"
)

func formatCSIDriverEndpoint(ep *ateapi.CsiDriverEndpoint) string {
	if ep == nil || ep.GetHost() == "" {
		return ""
	}
	return net.JoinHostPort(ep.GetHost(), strconv.Itoa(int(ep.GetPort())))
}

func formatCSIDriverTLS(tls *ateapi.CsiDriverTlsConfig) string {
	if tls == nil {
		return "disabled"
	}
	return "mtls (pod-identity)"
}

// PrintCSIDriversTo prints a slice of CSI drivers to the provided writer.
func PrintCSIDriversTo(out io.Writer, drivers []*ateapi.CsiDriver, format string) error {
	slices.SortFunc(drivers, func(a, b *ateapi.CsiDriver) int {
		return cmp.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())
	})
	switch format {
	case "json", "yaml":
		return printProto(out, &ateapi.ListCsiDriversResponse{CsiDrivers: drivers}, format)
	case "table":
		w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
		fmt.Fprintln(w, "NAME\tDRIVER\tCONTROLLER-ENDPOINT\tTLS\tAGE")
		for _, d := range drivers {
			fmt.Fprintf(
				w,
				"%s\t%s\t%s\t%s\t%s\n",
				d.GetMetadata().GetName(),
				d.GetDriverName(),
				formatCSIDriverEndpoint(d.GetControllerEndpoint()),
				formatCSIDriverTLS(d.GetTls()),
				formatAge(d.GetMetadata().GetCreateTime()),
			)
		}
		return w.Flush()
	default:
		return fmt.Errorf("unsupported format %q", format)
	}
}

// PrintCSIDriverTo prints a single CSI driver to the provided writer.
func PrintCSIDriverTo(out io.Writer, driver *ateapi.CsiDriver, format string) error {
	if format == "json" || format == "yaml" {
		return printProto(out, driver, format)
	}
	return PrintCSIDriversTo(out, []*ateapi.CsiDriver{driver}, format)
}
