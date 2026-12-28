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

// Command testserver is the one binary behind every plain helper pod the egress
// e2e suites stand up. A subcommand picks its behavior, so a single ko image
// backs all of them and a new origin-style test adds a subcommand here rather
// than a new image to build and push:
//
//	testserver grpc  --listen=:50051   a gRPC echo origin, cleartext HTTP/2
//	testserver http  --listen=:8080    an HTTP(S) origin serving /healthz, /echoheaders, POST /fetch and /dial
//	testserver egressprobe --listen=:8080  a client that drives the egress gateway
//	testserver websocket --listen=:8080  a websocket server that responds to PINGs
//	testserver tcp --listen=:9000  a server-first plain TCP banner and echo origin
//	testserver kill --cmdline-contains=X  SIGKILL matching processes, from a worker's PID namespace
//	testserver procstatus [--name=X]  report PID 1's and named processes' /proc status
//
// Each pod runs exactly one subcommand, so the wire behavior of any given pod is
// unchanged from when these were separate binaries -- the grpc pod still speaks
// nothing but gRPC, for instance. Given --tls-cert and --tls-key, http,
// websocket and grpc also serve over TLS on :8443 beside their cleartext
// --listen, so one pod answers both for the same name.
//
// The subcommand shape follows Kubernetes' test/images/agnhost: a single
// extendable CLI whose modes are cobra subcommands, matching the rest of this
// repo's binaries (see cmd/atenet).
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

func main() {
	root := &cobra.Command{
		Use:   "testserver",
		Short: "Multi-mode helper server for the egress e2e suites.",
	}
	root.AddCommand(newGRPCCmd(), newHTTPCmd(), newEgressProbeCmd(), newKillCmd(), newProcStatusCmd(), newWebsocketCmd(), newTCPCmd())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
