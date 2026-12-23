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
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

// fakeNameserver answers each query with rcode, or stays silent when answer
// returns false. It reports the names it was asked for.
func fakeNameserver(t *testing.T, answer func(name string) (rcode byte, ok bool)) (address string, queries *atomic.Int64) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	queries = new(atomic.Int64)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			queries.Add(1)
			var p dnsmessage.Parser
			if _, err := p.Start(buf[:n]); err != nil {
				continue
			}
			q, err := p.Question()
			if err != nil {
				continue
			}
			rcode, ok := answer(q.Name.String())
			if !ok {
				continue
			}
			resp := bytes.Clone(buf[:n])
			resp[2] |= 0x80
			resp[3] = rcode
			_, _ = pc.WriteTo(resp, from)
		}
	}()
	return pc.LocalAddr().String(), queries
}

func postDNS(t *testing.T, input dnsRequest) (int, dnsResponse) {
	t.Helper()
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	newHandler(http.DefaultClient).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/dns", bytes.NewReader(body)))
	var resp dnsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decoding %q: %v", rec.Body.String(), err)
	}
	return rec.Code, resp
}

func TestDNSCountsAnswersByResponseCode(t *testing.T) {
	server, queries := fakeNameserver(t, func(name string) (byte, bool) {
		if name == "blocked.example." {
			return byte(dnsmessage.RCodeNameError), true
		}
		return byte(dnsmessage.RCodeSuccess), true
	})

	status, resp := postDNS(t, dnsRequest{Name: "allowed.example", Count: 200, Concurrency: 4, Server: server})
	if status != http.StatusOK || resp.Error != "" {
		t.Fatalf("status = %d, error = %q", status, resp.Error)
	}
	if resp.Answered != 200 || resp.RCodes["Success"] != 200 || resp.Timeouts != 0 || resp.Failed != 0 {
		t.Errorf("response = %+v, want 200 NOERROR answers", resp)
	}
	if got := queries.Load(); got != 200 {
		t.Errorf("the nameserver saw %d queries, want 200", got)
	}
	if resp.PerSecond <= 0 || resp.LatencyUs.P50 <= 0 || resp.LatencyUs.P50 > resp.LatencyUs.P99 || resp.LatencyUs.P99 > resp.LatencyUs.Max*1.05 {
		t.Errorf("latency summary = %+v at %.0f/s is not ordered", resp.LatencyUs, resp.PerSecond)
	}
	total := 0
	for _, b := range resp.BucketsUs {
		total += b.Count
	}
	if total != 200 {
		t.Errorf("buckets hold %d observations, want 200", total)
	}

	_, resp = postDNS(t, dnsRequest{Name: "blocked.example.", Type: "aaaa", Count: 10, Server: server})
	if resp.Answered != 10 || resp.RCodes["NameError"] != 10 {
		t.Errorf("response = %+v, want 10 NXDOMAIN answers", resp)
	}
}

func TestDNSStopsAfterTheDuration(t *testing.T) {
	server, _ := fakeNameserver(t, func(string) (byte, bool) { return 0, true })
	start := time.Now()
	status, resp := postDNS(t, dnsRequest{Name: "example.com", DurationMs: 200, Concurrency: 2, Server: server})
	if status != http.StatusOK || resp.Answered == 0 {
		t.Fatalf("status = %d, response = %+v", status, resp)
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond || elapsed > 5*time.Second {
		t.Errorf("ran for %v, want about 200ms", elapsed)
	}
}

func TestDNSCountsTimeouts(t *testing.T) {
	server, _ := fakeNameserver(t, func(string) (byte, bool) { return 0, false })
	_, resp := postDNS(t, dnsRequest{Name: "example.com", Count: 3, TimeoutMs: 20, Server: server})
	if resp.Timeouts != 3 || resp.Answered != 0 {
		t.Errorf("response = %+v, want 3 timeouts", resp)
	}
}

func TestDNSRejectsBadRequests(t *testing.T) {
	for name, input := range map[string]dnsRequest{
		"no name":              {Count: 1},
		"no count or duration": {Name: "example.com"},
		"unknown type":         {Name: "example.com", Count: 1, Type: "AXFR"},
		"too many":             {Name: "example.com", Count: dnsMaxQueries + 1},
		"too long":             {Name: "example.com", DurationMs: int(dnsMaxDuration.Milliseconds()) + 1},
		"too concurrent":       {Name: "example.com", Count: 1, Concurrency: dnsMaxConcurrency + 1},
		"bad label":            {Name: "a..example.com", Count: 1},
	} {
		if status, resp := postDNS(t, input); status != http.StatusBadRequest || resp.Error == "" {
			t.Errorf("%s: status = %d, error = %q, want 400", name, status, resp.Error)
		}
	}
	rec := httptest.NewRecorder()
	newHandler(http.DefaultClient).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dns", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /dns: status = %d, want 405", rec.Code)
	}
}

func TestFirstNameserver(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(path, []byte("# sandbox\nsearch example\nnameserver 169.254.17.1\nnameserver 10.0.0.1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := firstNameserver(path); err != nil || got != "169.254.17.1:53" {
		t.Errorf("firstNameserver() = %q, %v", got, err)
	}
	if err := os.WriteFile(path, []byte("search example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := firstNameserver(path); err == nil {
		t.Error("firstNameserver() with no nameserver succeeded")
	}
}

func TestDNSPercentile(t *testing.T) {
	buckets := []dnsBucket{{LeUs: 100, Count: 90}, {LeUs: 200, Count: 9}, {LeUs: 400, Count: 1}}
	for q, want := range map[float64]float64{0.5: 100, 0.9: 100, 0.95: 200, 0.99: 200, 1: 400} {
		if got := dnsPercentile(buckets, 100, q); got != want {
			t.Errorf("dnsPercentile(%v) = %v, want %v", q, got, want)
		}
	}
}
