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
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

const (
	dnsMaxQueries     = 5_000_000
	dnsMaxDuration    = 2 * time.Minute
	dnsMaxConcurrency = 256
	// dnsDefaultTimeout is above the 5 s the DNS relay gives the egress PEP,
	// so a query the relay answers SERVFAIL after that wait is counted as
	// SERVFAIL, not as a timeout here.
	dnsDefaultTimeout = 6 * time.Second
	// dnsBucketGrowth is the ratio between the upper bounds of consecutive
	// latency buckets: percentiles read from them are within 5%.
	dnsBucketGrowth = 1.05
	resolvConfPath  = "/etc/resolv.conf"
)

// dnsRequest asks the Actor to send DNS queries for Name to its nameserver,
// Concurrency at a time, each on its own UDP socket, one query in flight per
// socket. It stops after Count queries or DurationMs, whichever comes first;
// at least one of the two must be set.
type dnsRequest struct {
	Name string `json:"name"`
	// Type is the record type: A (default), AAAA, TXT, or HTTPS.
	Type        string `json:"type,omitempty"`
	Count       int    `json:"count,omitempty"`
	DurationMs  int    `json:"durationMs,omitempty"`
	Concurrency int    `json:"concurrency,omitempty"`
	// TimeoutMs bounds the wait for one answer. Default 6000.
	TimeoutMs int `json:"timeoutMs,omitempty"`
	// Server is the nameserver as host:port. Default: the first nameserver
	// in the Actor's /etc/resolv.conf, which is the sandbox's DNS relay.
	Server string `json:"server,omitempty"`
}

// dnsBucket counts the lookups whose latency is at most LeUs microseconds
// and above the previous bucket's bound. Buckets from several Actors add up.
type dnsBucket struct {
	LeUs  float64 `json:"leUs"`
	Count int     `json:"count"`
}

type dnsLatency struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

type dnsResponse struct {
	Server string `json:"server,omitempty"`
	// Answered counts queries that got a DNS response, whatever its code.
	Answered int `json:"answered"`
	// Timeouts counts queries with no response within the timeout.
	Timeouts int `json:"timeouts"`
	// Failed counts queries that could not be sent or received.
	Failed int `json:"failed"`
	// RCodes counts the responses by DNS response code.
	RCodes    map[string]int `json:"rcodes,omitempty"`
	ElapsedMs float64        `json:"elapsedMs"`
	// PerSecond is Answered over the elapsed time.
	PerSecond float64 `json:"perSecond"`
	// LatencyUs summarizes the answered queries, in microseconds.
	LatencyUs dnsLatency  `json:"latencyUs"`
	BucketsUs []dnsBucket `json:"bucketsUs,omitempty"`
	Error     string      `json:"error,omitempty"`
}

var dnsQueryTypes = map[string]dnsmessage.Type{
	"":      dnsmessage.TypeA,
	"A":     dnsmessage.TypeA,
	"AAAA":  dnsmessage.TypeAAAA,
	"TXT":   dnsmessage.TypeTXT,
	"HTTPS": dnsmessage.TypeHTTPS,
}

// dnsTally is one worker's results.
type dnsTally struct {
	answered, timeouts, failed int
	rcodes                     map[dnsmessage.RCode]int
	buckets                    map[int]int
	sumUs, maxUs               float64
}

func newDNSTally() *dnsTally {
	return &dnsTally{rcodes: map[dnsmessage.RCode]int{}, buckets: map[int]int{}}
}

func dnsBucketIndex(us float64) int {
	if us <= 1 {
		return 0
	}
	return int(math.Ceil(math.Log(us) / math.Log(dnsBucketGrowth)))
}

func (t *dnsTally) observe(rcode dnsmessage.RCode, elapsed time.Duration) {
	us := float64(elapsed.Nanoseconds()) / 1e3
	t.answered++
	t.rcodes[rcode]++
	t.buckets[dnsBucketIndex(us)]++
	t.sumUs += us
	t.maxUs = max(t.maxUs, us)
}

func (t *dnsTally) merge(o *dnsTally) {
	t.answered += o.answered
	t.timeouts += o.timeouts
	t.failed += o.failed
	for k, v := range o.rcodes {
		t.rcodes[k] += v
	}
	for k, v := range o.buckets {
		t.buckets[k] += v
	}
	t.sumUs += o.sumUs
	t.maxUs = max(t.maxUs, o.maxUs)
}

func (t *dnsTally) response(server string, elapsed time.Duration) dnsResponse {
	resp := dnsResponse{
		Server:    server,
		Answered:  t.answered,
		Timeouts:  t.timeouts,
		Failed:    t.failed,
		ElapsedMs: float64(elapsed.Microseconds()) / 1e3,
	}
	if elapsed > 0 {
		resp.PerSecond = float64(t.answered) / elapsed.Seconds()
	}
	if len(t.rcodes) > 0 {
		resp.RCodes = map[string]int{}
		for code, n := range t.rcodes {
			resp.RCodes[strings.TrimPrefix(code.String(), "RCode")] = n
		}
	}
	indexes := make([]int, 0, len(t.buckets))
	for i := range t.buckets {
		indexes = append(indexes, i)
	}
	sort.Ints(indexes)
	for _, i := range indexes {
		resp.BucketsUs = append(resp.BucketsUs, dnsBucket{LeUs: math.Pow(dnsBucketGrowth, float64(i)), Count: t.buckets[i]})
	}
	if t.answered > 0 {
		resp.LatencyUs = dnsLatency{
			P50:  dnsPercentile(resp.BucketsUs, t.answered, 0.50),
			P90:  dnsPercentile(resp.BucketsUs, t.answered, 0.90),
			P99:  dnsPercentile(resp.BucketsUs, t.answered, 0.99),
			Max:  t.maxUs,
			Mean: t.sumUs / float64(t.answered),
		}
	}
	return resp
}

// dnsPercentile returns the upper bound of the bucket holding the q-th
// quantile of total observations.
func dnsPercentile(buckets []dnsBucket, total int, q float64) float64 {
	rank := int(math.Ceil(q * float64(total)))
	seen := 0
	for _, b := range buckets {
		seen += b.Count
		if seen >= rank {
			return b.LeUs
		}
	}
	return 0
}

// firstNameserver returns the first nameserver of a resolv.conf file as
// host:53.
func firstNameserver(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && fields[0] == "nameserver" {
			return net.JoinHostPort(fields[1], "53"), nil
		}
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("no nameserver in %s", path)
}

func buildDNSQuery(name string, qtype dnsmessage.Type) ([]byte, error) {
	if !strings.HasSuffix(name, ".") {
		name += "."
	}
	qname, err := dnsmessage.NewName(name)
	if err != nil {
		return nil, fmt.Errorf("invalid name %q: %w", name, err)
	}
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{RecursionDesired: true})
	if err := b.StartQuestions(); err != nil {
		return nil, err
	}
	if err := b.Question(dnsmessage.Question{Name: qname, Type: qtype, Class: dnsmessage.ClassINET}); err != nil {
		return nil, fmt.Errorf("invalid name %q: %w", name, err)
	}
	return b.Finish()
}

// runDNSWorker sends queries one at a time on its own socket until next
// reports there are none left or ctx ends.
func runDNSWorker(ctx context.Context, server string, query []byte, timeout time.Duration, next func() bool) *dnsTally {
	tally := newDNSTally()
	conn, err := net.Dial("udp", server)
	if err != nil {
		tally.failed++
		return tally
	}
	defer conn.Close()

	msg := append([]byte(nil), query...)
	buf := make([]byte, 65535)
	var id uint16
	for ctx.Err() == nil && next() {
		id++
		binary.BigEndian.PutUint16(msg[0:2], id)
		start := time.Now()
		if _, err := conn.Write(msg); err != nil {
			tally.failed++
			continue
		}
		_ = conn.SetReadDeadline(start.Add(timeout))
		for {
			n, err := conn.Read(buf)
			if err != nil {
				var netErr net.Error
				if errors.As(err, &netErr) && netErr.Timeout() {
					tally.timeouts++
				} else {
					tally.failed++
				}
				break
			}
			// A late answer to an earlier query that timed out: keep waiting.
			if n < 12 || binary.BigEndian.Uint16(buf[0:2]) != id || buf[2]&0x80 == 0 {
				continue
			}
			tally.observe(dnsmessage.RCode(buf[3]&0x0f), time.Since(start))
			break
		}
	}
	return tally
}

// runDNSQueries runs the load described by input and returns its summary.
func runDNSQueries(ctx context.Context, input dnsRequest) (dnsResponse, error) {
	qtype, ok := dnsQueryTypes[strings.ToUpper(input.Type)]
	if !ok {
		return dnsResponse{}, fmt.Errorf("unsupported type %q", input.Type)
	}
	if input.Name == "" {
		return dnsResponse{}, errors.New("name is required")
	}
	query, err := buildDNSQuery(input.Name, qtype)
	if err != nil {
		return dnsResponse{}, err
	}
	if input.Count < 0 || input.Count > dnsMaxQueries {
		return dnsResponse{}, fmt.Errorf("count must be between 0 and %d", dnsMaxQueries)
	}
	duration := time.Duration(input.DurationMs) * time.Millisecond
	if duration < 0 || duration > dnsMaxDuration {
		return dnsResponse{}, fmt.Errorf("durationMs must be between 0 and %d", dnsMaxDuration.Milliseconds())
	}
	if input.Count == 0 && duration == 0 {
		return dnsResponse{}, errors.New("count or durationMs is required")
	}
	concurrency := input.Concurrency
	if concurrency == 0 {
		concurrency = 1
	}
	if concurrency < 0 || concurrency > dnsMaxConcurrency {
		return dnsResponse{}, fmt.Errorf("concurrency must be between 1 and %d", dnsMaxConcurrency)
	}
	timeout := dnsDefaultTimeout
	if input.TimeoutMs > 0 {
		timeout = time.Duration(input.TimeoutMs) * time.Millisecond
	}
	server := input.Server
	if server == "" {
		if server, err = firstNameserver(resolvConfPath); err != nil {
			return dnsResponse{}, fmt.Errorf("finding the nameserver: %w", err)
		}
	}

	if duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, duration)
		defer cancel()
	}
	var mu sync.Mutex
	remaining := input.Count
	next := func() bool {
		if input.Count == 0 {
			return true
		}
		mu.Lock()
		defer mu.Unlock()
		if remaining == 0 {
			return false
		}
		remaining--
		return true
	}

	total := newDNSTally()
	var wg sync.WaitGroup
	start := time.Now()
	for range concurrency {
		wg.Go(func() {
			tally := runDNSWorker(ctx, server, query, timeout, next)
			mu.Lock()
			defer mu.Unlock()
			total.merge(tally)
		})
	}
	wg.Wait()
	return total.response(server, time.Since(start)), nil
}

// handleDNS sends DNS queries from inside the Actor and reports how they
// were answered and how long they took. It measures the Actor's DNS path
// directly, without the HTTP request a fetch adds.
func handleDNS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, dnsResponse{Error: "method must be POST"})
		return
	}
	var input dnsRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody)).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, dnsResponse{Error: fmt.Sprintf("invalid JSON payload: %v", err)})
		return
	}
	resp, err := runDNSQueries(r.Context(), input)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, dnsResponse{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
