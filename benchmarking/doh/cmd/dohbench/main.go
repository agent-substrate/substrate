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

// dohbench measures the egress gateway's DNS over HTTPS endpoint with a client
// that talks to the gateway directly, without atunnel.
//
//	dohbench mint  signs an actor client credential with the cluster's
//	               actor-identity CA.
//	dohbench load  sends GET /dns-query requests over HTTP/2 with that
//	               credential and reports throughput and latency.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/localca"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: dohbench mint|load [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "mint":
		err = mint(os.Args[2:])
	case "load":
		err = load(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dohbench:", err)
		os.Exit(1)
	}
}

// mint writes a credential bundle for an actor to stdout: the PKCS#8 key, then
// the certificate, as internal/credbundle parses it. The certificate is what
// ate-api-server mints for atunnel.
func mint(args []string) error {
	fs := flag.NewFlagSet("mint", flag.ExitOnError)
	poolFile := fs.String("ca-pool", "", "File holding the `pool` key of the actor-id-ca-pool Secret.")
	atespace := fs.String("atespace", "", "Atespace of the actor.")
	actor := fs.String("actor", "", "Name of the actor.")
	lifetime := fs.Duration("lifetime", time.Hour, "Validity of the certificate.")
	_ = fs.Parse(args)
	if *poolFile == "" || *atespace == "" || *actor == "" {
		return errors.New("--ca-pool, --atespace and --actor are required")
	}

	wire, err := os.ReadFile(*poolFile)
	if err != nil {
		return err
	}
	pool, err := localca.Unmarshal(wire)
	if err != nil {
		return fmt.Errorf("parsing the actor-identity CA pool: %w", err)
	}
	if len(pool.CAs) == 0 {
		return errors.New("the actor-identity CA pool holds no CA")
	}
	// CAs[0] is the one that signs: ateapi's MintCert makes the same choice.
	ca := pool.CAs[0]

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	template := &x509.Certificate{
		URIs: []*url.URL{{
			Scheme: "spiffe",
			Host:   "substrate-actor.local",
			Path:   path.Join("worker-for-actor", *atespace, *actor),
		}},
		NotBefore:             time.Now().Add(-5 * time.Minute),
		NotAfter:              time.Now().Add(*lifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		Issuer:                pkix.Name{CommonName: "api.ate-system.svc.cluster.local"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.RootCertificate, key.Public(), ca.SigningKey)
	if err != nil {
		return fmt.Errorf("signing the actor certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err := pem.Encode(os.Stdout, &pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}); err != nil {
		return err
	}
	return pem.Encode(os.Stdout, &pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// result is what load prints, as JSON.
type result struct {
	Name        string  `json:"name"`
	Connections int     `json:"connections"`
	InFlight    int     `json:"inFlight"`
	Seconds     float64 `json:"seconds"`
	// WarmupSeconds is how long the same load ran before the measurement.
	WarmupSeconds float64 `json:"warmupSeconds"`
	Requests      int     `json:"requests"`
	Errors        int     `json:"errors"`
	FirstError    string  `json:"firstError,omitempty"`
	// RequestsPerSecond counts answered requests only.
	RequestsPerSecond float64 `json:"requestsPerSecond"`
	P50Micros         int64   `json:"p50Micros"`
	P90Micros         int64   `json:"p90Micros"`
	P99Micros         int64   `json:"p99Micros"`
	MaxMicros         int64   `json:"maxMicros"`
	// Statuses and RCodes count the answers by HTTP status and by DNS
	// response code.
	Statuses map[int]int    `json:"statuses"`
	RCodes   map[string]int `json:"rcodes"`
	// ClientCPUSeconds is the CPU time this process used while measuring, and
	// ClientCPUs the number of CPUs it could use. A client near its limit
	// measures itself, not the gateway.
	ClientCPUSeconds float64 `json:"clientCPUSeconds"`
	ClientCPUs       int     `json:"clientCPUs"`
}

// cpuSeconds is the user and system CPU time this process has used.
func cpuSeconds() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	seconds := func(tv syscall.Timeval) float64 { return float64(tv.Sec) + float64(tv.Usec)/1e6 }
	return seconds(usage.Utime) + seconds(usage.Stime)
}

// load keeps a fixed number of requests in flight on each of a fixed number of
// connections for a fixed time.
func load(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	gateway := fs.String("gateway", "", "Gateway address as host:port. The host is also the TLS server name.")
	credential := fs.String("credential", "", "Actor credential bundle from `dohbench mint`.")
	trustBundle := fs.String("trust-bundle", "", "PEM roots that verify the gateway's certificate.")
	name := fs.String("name", "", "Fully qualified name to query, ending in a dot.")
	connections := fs.Int("connections", 1, "HTTP/2 connections to open.")
	inFlight := fs.Int("in-flight", 16, "Requests in flight per connection.")
	duration := fs.Duration("duration", 30*time.Second, "How long to measure.")
	warmup := fs.Duration("warmup", 3*time.Second, "How long to send before measuring.")
	_ = fs.Parse(args)
	if *gateway == "" || *credential == "" || *trustBundle == "" || *name == "" {
		return errors.New("--gateway, --credential, --trust-bundle and --name are required")
	}

	target, err := dnsQueryURL(*gateway, *name)
	if err != nil {
		return err
	}
	serverName, _, err := net.SplitHostPort(*gateway)
	if err != nil {
		return err
	}
	rootPEM, err := os.ReadFile(*trustBundle)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(rootPEM) {
		return fmt.Errorf("%s holds no certificate", *trustBundle)
	}
	tlsConfig := &tls.Config{
		MinVersion:           tls.VersionTLS12,
		RootCAs:              roots,
		ServerName:           serverName,
		GetClientCertificate: credbundle.ClientLoader(*credential),
		NextProtos:           []string{"h2"},
	}

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*duration)
	defer cancel()
	measureFrom := time.Now().Add(*warmup)

	var (
		mu      sync.Mutex
		out     = result{Name: *name, Connections: *connections, InFlight: *inFlight, Statuses: map[int]int{}, RCodes: map[string]int{}, ClientCPUs: runtime.GOMAXPROCS(0)}
		samples []int64
		wg      sync.WaitGroup
	)
	var cpuAtStart float64
	measuring := time.AfterFunc(*warmup, func() {
		mu.Lock()
		defer mu.Unlock()
		cpuAtStart = cpuSeconds()
	})
	defer measuring.Stop()
	for range *connections {
		// One transport per connection: a single transport would open more
		// connections on its own under load.
		var protocols http.Protocols
		protocols.SetHTTP2(true)
		client := &http.Client{Transport: &http.Transport{
			TLSClientConfig:    tlsConfig.Clone(),
			Protocols:          &protocols,
			DisableCompression: true,
		}}
		for range *inFlight {
			wg.Go(func() {
				var (
					local    []int64
					statuses = map[int]int{}
					rcodes   = map[string]int{}
					failures int
					first    string
				)
				for ctx.Err() == nil {
					start := time.Now()
					status, rcode, err := exchange(ctx, client, target)
					if start.Before(measureFrom) {
						continue
					}
					if err != nil {
						if ctx.Err() != nil {
							break
						}
						failures++
						if first == "" {
							first = err.Error()
						}
						continue
					}
					local = append(local, time.Since(start).Microseconds())
					statuses[status]++
					rcodes[rcode]++
				}
				mu.Lock()
				defer mu.Unlock()
				samples = append(samples, local...)
				out.Errors += failures
				if out.FirstError == "" {
					out.FirstError = first
				}
				for k, v := range statuses {
					out.Statuses[k] += v
				}
				for k, v := range rcodes {
					out.RCodes[k] += v
				}
			})
		}
	}
	wg.Wait()
	mu.Lock()
	out.ClientCPUSeconds = cpuSeconds() - cpuAtStart
	mu.Unlock()

	out.Seconds = duration.Seconds()
	out.WarmupSeconds = warmup.Seconds()
	out.Requests = len(samples)
	out.RequestsPerSecond = float64(len(samples)) / duration.Seconds()
	if len(samples) > 0 {
		slices.Sort(samples)
		at := func(p float64) int64 { return samples[min(len(samples)-1, int(p*float64(len(samples))))] }
		out.P50Micros, out.P90Micros, out.P99Micros = at(0.50), at(0.90), at(0.99)
		out.MaxMicros = samples[len(samples)-1]
	}
	enc := json.NewEncoder(os.Stdout)
	return enc.Encode(out)
}

// dnsQueryURL is the RFC 8484 GET for an A query for name with transaction ID
// 0, as atunnel sends it.
func dnsQueryURL(gateway, name string) (string, error) {
	qname, err := dnsmessage.NewName(name)
	if err != nil || name[len(name)-1] != '.' {
		return "", fmt.Errorf("%q is not a fully qualified DNS name ending in a dot", name)
	}
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{RecursionDesired: true})
	if err := b.StartQuestions(); err != nil {
		return "", err
	}
	if err := b.Question(dnsmessage.Question{Name: qname, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}); err != nil {
		return "", err
	}
	query, err := b.Finish()
	if err != nil {
		return "", err
	}
	return "https://" + gateway + protocol.DoHPath + "?" + protocol.DoHQueryParam + "=" + base64.RawURLEncoding.EncodeToString(query), nil
}

// exchange sends one query and returns the HTTP status and the DNS response
// code.
func exchange(ctx context.Context, client *http.Client, target string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Accept", protocol.DoHMediaType)
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 65535))
	if err != nil {
		return 0, "", err
	}
	rcode := "none"
	if resp.StatusCode == http.StatusOK && protocol.ResponseSanityCheck(body) {
		rcode = dnsmessage.RCode(body[3] & 0x0f).String()
	}
	return resp.StatusCode, rcode, nil
}
