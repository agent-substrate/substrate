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
	"fmt"
	"log"
	"net/http"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// websocketNextProtos makes the websocket origin prefer HTTP/2 over TLS, as
// most public origins do. It takes a WebSocket handshake over HTTP/1.1 only,
// so a proxy that lets ALPN pick h2 for the handshake fails against it.
var websocketNextProtos = []string{"h2", "http/1.1"}

func newWebsocketHandler(echo bool) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// /hang never answers: it returns once the request's connection closes.
	// /hanging reports how many /hang requests are waiting, so a test can
	// suspend the actor while one is in flight.
	var hanging atomic.Int64
	mux.HandleFunc("/hang", func(_ http.ResponseWriter, r *http.Request) {
		hanging.Add(1)
		defer hanging.Add(-1)
		<-r.Context().Done()
	})
	mux.HandleFunc("/hanging", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, hanging.Load())
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Print("upgrade:", err)
			return
		}
		defer c.Close()
		for {
			mt, message, err := c.ReadMessage()
			if err != nil {
				log.Println("read:", err)
				break
			}
			log.Printf("recv: %s", message)

			var response []byte
			switch {
			case echo:
				response = message
			case string(message) == "PING":
				response = []byte("PONG")
			default:
				continue
			}
			if err := c.WriteMessage(mt, response); err != nil {
				log.Println("write:", err)
				break
			}
		}
	})
	return mux
}

func newWebsocketCmd() *cobra.Command {
	var (
		listenAddress string
		certFile      string
		keyFile       string
		echo          bool
	)
	cmd := &cobra.Command{
		Use:   "websocket",
		Short: "Serve a websocket server for e2e tests.",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			server := &http.Server{
				Addr:    listenAddress,
				Handler: newWebsocketHandler(echo),
			}
			log.Printf("testserver websocket: listening on %s", listenAddress)
			return serveHTTP(server, certFile, keyFile, websocketNextProtos)
		},
	}
	cmd.Flags().StringVar(&listenAddress, "listen", ":80", "Address the websocket server serves cleartext on.")
	cmd.Flags().StringVar(&certFile, "tls-cert", "", "PEM certificate file; with --tls-key, also serves HTTPS on :8443.")
	cmd.Flags().StringVar(&keyFile, "tls-key", "", "PEM private key file; with --tls-cert, also serves HTTPS on :8443.")
	cmd.Flags().BoolVar(&echo, "echo", false, "Echo every WebSocket message with its original type and payload.")
	return cmd
}
