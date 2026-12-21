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

package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
)

// ErrEgressNotActive reports that an actor has no usable egress to send a DNS
// query on: no gateway, not activated yet, deactivated, or its certificate
// has expired.
var ErrEgressNotActive = errors.New("egress: actor egress is not active")

// dnsExchanger is a tunnelDialer that can also carry DNS queries.
type dnsExchanger interface {
	ExchangeDNS(ctx context.Context, query []byte) (protocol.DoHAnswer, error)
}

var _ dnsExchanger = (*Client)(nil)

// ExchangeDNS sends one DNS query to the egress gateway as DNS over HTTPS
// (RFC 8484) and returns the DNS message it answers with.
//
// The request is a GET on the same mTLS connections the actor's CONNECT
// tunnels use, so the gateway identifies the actor from the same certificate
// and DNS needs no address of its own. Only a 200 response carrying a DNS
// message is an answer. Whether that message is the right one for the query
// is the caller's check.
func (c *Client) ExchangeDNS(ctx context.Context, query []byte) (protocol.DoHAnswer, error) {
	for {
		h2Conn, wasVerified, h1Conn, err := c.acquireConn(ctx)
		if err != nil {
			return protocol.DoHAnswer{}, err
		}
		if h1Conn != nil {
			return c.exchangeDNSH1(ctx, h1Conn, query)
		}
		answer, retry, err := c.exchangeDNSH2(ctx, h2Conn, wasVerified, query)
		if retry {
			continue
		}
		return answer, err
	}
}

func (c *Client) newDNSRequest(ctx context.Context, query []byte) (*http.Request, error) {
	target := &url.URL{
		Scheme:   "https",
		Host:     c.gatewayAddress,
		Path:     protocol.DoHPath,
		RawQuery: protocol.DoHQueryParam + "=" + base64.RawURLEncoding.EncodeToString(query),
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("egress: building DNS request: %w", err)
	}
	req.Header.Set("Accept", protocol.DoHMediaType)
	return req, nil
}

// exchangeDNSH2 sends the query as one stream of h2Conn, which acquireConn
// reserved. It reports retry when the connection went away under a request
// that can safely be sent again on another one.
func (c *Client) exchangeDNSH2(ctx context.Context, h2Conn *h2ClientConn, wasVerified bool, query []byte) (protocol.DoHAnswer, bool, error) {
	req, err := c.newDNSRequest(ctx, query)
	if err != nil {
		h2Conn.cc.Release()
		return protocol.DoHAnswer{}, false, err
	}
	resp, err := h2Conn.cc.RoundTrip(req)
	if err != nil {
		if h2Conn.isClosed() {
			c.removeH2Conn(h2Conn)
			if h2Conn.cc.InFlight() == 0 {
				_ = h2Conn.cc.Close()
			}
		}
		// Same rule as a CONNECT: a connection that worked before and has
		// now closed or stopped taking streams is replaced, not reported.
		if (wasVerified || h2Conn.retired.Load()) && ctx.Err() == nil && (h2Conn.isClosed() || h2Conn.cc.Available() == 0) {
			c.removeH2Conn(h2Conn)
			return protocol.DoHAnswer{}, true, nil
		}
		return protocol.DoHAnswer{}, false, fmt.Errorf("egress: DNS exchange with egress gateway: %w", h2Conn.connErr(err))
	}
	defer resp.Body.Close()
	h2Conn.verified.Store(true)
	answer, err := readDNSResponse(resp)
	return answer, false, err
}

// exchangeDNSH1 sends the query on a fresh HTTP/1.1 connection and closes it.
// A gateway that offers only HTTP/1.1 pays a TLS handshake per query, which
// is why the contract asks the PEP for HTTP/2.
func (c *Client) exchangeDNSH1(ctx context.Context, tlsConn *tls.Conn, query []byte) (protocol.DoHAnswer, error) {
	defer tlsConn.Close()
	stop := context.AfterFunc(ctx, func() { _ = tlsConn.SetDeadline(time.Now()) })
	defer stop()

	req, err := c.newDNSRequest(ctx, query)
	if err != nil {
		return protocol.DoHAnswer{}, err
	}
	req.Close = true
	if err := req.Write(tlsConn); err != nil {
		return protocol.DoHAnswer{}, fmt.Errorf("egress: writing DNS request: %w", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(tlsConn), req)
	if err != nil {
		return protocol.DoHAnswer{}, fmt.Errorf("egress: reading DNS response: %w", err)
	}
	defer resp.Body.Close()
	return readDNSResponse(resp)
}

// readDNSResponse returns the answer of a DoH response, or an error if the
// response is anything other than a 200 carrying a DNS message.
func readDNSResponse(resp *http.Response) (protocol.DoHAnswer, error) {
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return protocol.DoHAnswer{}, fmt.Errorf("egress: gateway answered the DNS request with %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != protocol.DoHMediaType {
		return protocol.DoHAnswer{}, fmt.Errorf("egress: gateway answered the DNS request with content type %q, want %s", resp.Header.Get("Content-Type"), protocol.DoHMediaType)
	}
	answer, err := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxMessageSize+1))
	if err != nil {
		return protocol.DoHAnswer{}, fmt.Errorf("egress: reading DNS response: %w", err)
	}
	if len(answer) > protocol.MaxMessageSize {
		return protocol.DoHAnswer{}, fmt.Errorf("egress: gateway's DNS response is larger than %d bytes", protocol.MaxMessageSize)
	}
	return protocol.DoHAnswer{
		Message:   answer,
		Correlate: resp.Header.Get(protocol.DoHCorrelateHeader) == "true",
	}, nil
}

// ExchangeDNS sends one DNS query of the actor to its egress gateway and
// returns the gateway's answer. It fails with ErrEgressNotActive when the
// actor has no egress to send it on, and stops when the actor is deactivated.
func (e *Proxy) ExchangeDNS(ctx context.Context, actorUID string, query []byte) (protocol.DoHAnswer, error) {
	e.mu.Lock()
	active := e.active[actorUID]
	if active == nil || active.ctx.Err() != nil || active.dialer == nil {
		e.mu.Unlock()
		return protocol.DoHAnswer{}, ErrEgressNotActive
	}
	// As for a new tunnel: an expired certificate carries nothing new.
	if time.Now().Compare(active.expiresAt) >= 0 {
		e.mu.Unlock()
		return protocol.DoHAnswer{}, fmt.Errorf("%w: actor has no valid certificate", ErrEgressNotActive)
	}
	exchanger, ok := active.dialer.(dnsExchanger)
	if !ok {
		e.mu.Unlock()
		return protocol.DoHAnswer{}, fmt.Errorf("%w: its gateway client does not carry DNS", ErrEgressNotActive)
	}
	active.wg.Add(1)
	e.mu.Unlock()
	defer active.wg.Done()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(active.ctx, cancel)
	defer stop()
	return exchanger.ExchangeDNS(ctx, query)
}
