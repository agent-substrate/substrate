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

package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

const defaultTCPBanner = "BANNER ready"

// tcpConnTimeout bounds idle reads and writes so probes or hung clients cannot
// accumulate goroutines.
const tcpConnTimeout = 5 * time.Second

func serveTCP(ln net.Listener, banner string) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go handleTCPConn(conn, banner)
	}
}

// handleTCPConn speaks first with banner, then echoes one client line. Speaking
// first forces the egress gateway to relay without sniffing for HTTP or TLS.
func handleTCPConn(conn net.Conn, banner string) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(tcpConnTimeout))
	if _, err := fmt.Fprintf(conn, "%s\n", banner); err != nil {
		return
	}
	line, err := bufio.NewReader(io.LimitReader(conn, 4096)).ReadString('\n')
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(conn, "ECHO %s\n", strings.TrimRight(line, "\r\n"))
}

func newTCPCmd() *cobra.Command {
	var (
		listenAddress string
		banner        string
	)
	cmd := &cobra.Command{
		Use:   "tcp",
		Short: "Serve a server-first plain TCP banner and echo server for e2e tests.",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			ln, err := net.Listen("tcp", listenAddress)
			if err != nil {
				return err
			}
			defer ln.Close()
			log.Printf("testserver tcp: listening on %s", ln.Addr())
			return serveTCP(ln, banner)
		},
	}
	cmd.Flags().StringVar(&listenAddress, "listen", ":9000", "Address the TCP server listens on.")
	cmd.Flags().StringVar(&banner, "banner", defaultTCPBanner, "Greeting line written as soon as a client connects.")
	return cmd
}
