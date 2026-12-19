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
	"context"
	"log/slog"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
)

// collectCorrelations returns the ate.dns.correlation.connections count for
// each ate.dns.correlation value.
func collectCorrelations(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != correlationsMetric {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic || m.Unit != "{connection}" {
				t.Fatalf("%s is %T, unit %q, want a monotonic Sum[int64] in {connection}", m.Name, m.Data, m.Unit)
			}
			for _, dp := range sum.DataPoints {
				v, _ := dp.Attributes.Value(ateattr.DNSCorrelationKey)
				got[v.AsString()] += dp.Value
			}
		}
	}
	return got
}

// fakeAddress returns the fake IPv4 address table gives name.
func fakeAddress(t *testing.T, table *fakeip.Map, name string) netip.Addr {
	t.Helper()
	addr, _ := table.Address(name)
	if !addr.IsValid() {
		t.Fatalf("no fake address left for %q", name)
	}
	return addr
}

// fakeAddress6 returns the fake IPv6 address table gives name.
func fakeAddress6(t *testing.T, table *fakeip.Map, name string) netip.Addr {
	t.Helper()
	addr, _ := table.Address6(name)
	if !addr.IsValid() {
		t.Fatalf("no fake IPv6 address left for %q", name)
	}
	return addr
}

// unusedFakeAddress returns a fake address that table gave to no name.
func unusedFakeAddress(t *testing.T, table *fakeip.Map, used netip.Addr) netip.Addr {
	t.Helper()
	unused := used.Next()
	if !table.Contains(unused) {
		unused = used.Prev()
	}
	if name, ok := table.Name(unused); ok {
		t.Fatalf("%s belongs to %q, want a fake address with no name", unused, name)
	}
	return unused
}

func TestNamedDestination(t *testing.T) {
	names := fakeip.New(slog.Default())
	fake := fakeAddress(t, names, "db.example.com")
	fake6 := fakeAddress6(t, names, "db.example.com")
	unused := net.JoinHostPort(unusedFakeAddress(t, names, fake).String(), "5432")
	unused6 := net.JoinHostPort(unusedFakeAddress(t, names, fake6).String(), "5432")

	tests := []struct {
		name     string
		address  string
		want     string
		wantFake bool
	}{
		{name: "fake IPv4 address", address: net.JoinHostPort(fake.String(), "5432"), want: "db.example.com:5432", wantFake: true},
		{name: "fake IPv6 address", address: net.JoinHostPort(fake6.String(), "5432"), want: "db.example.com:5432", wantFake: true},
		{name: "fake IPv4 address that belongs to no name", address: unused, want: unused, wantFake: true},
		{name: "fake IPv6 address that belongs to no name", address: unused6, want: unused6, wantFake: true},
		{name: "real address", address: "93.184.216.34:443", want: "93.184.216.34:443"},
		{name: "real IPv6 address", address: "[2001:db8::1]:443", want: "[2001:db8::1]:443"},
		{name: "not an address", address: "db.example.com:5432", want: "db.example.com:5432"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, fake := namedDestination(names, tc.address)
			if got != tc.want || fake != tc.wantFake {
				t.Errorf("namedDestination(%s) = %q, %t, want %q, %t", tc.address, got, fake, tc.want, tc.wantFake)
			}
		})
	}
}

func TestEgressTunnelsFakeAddressToItsName(t *testing.T) {
	names := fakeip.New(slog.Default())
	fakeAddr := fakeAddress(t, names, "db.example.com")
	fakeAddr6 := fakeAddress6(t, names, "db.example.com")
	fake := net.JoinHostPort(fakeAddr.String(), "5432")
	fake6 := net.JoinHostPort(fakeAddr6.String(), "5432")
	unused := net.JoinHostPort(unusedFakeAddress(t, names, fakeAddr).String(), "5432")
	unused6 := net.JoinHostPort(unusedFakeAddress(t, names, fakeAddr6).String(), "5432")

	tests := []struct {
		name string
		// names is the table the actor's listener is bound with.
		names *fakeip.Map
		// dialed is the address the actor connected to.
		dialed string
		// wantTunnels are the destinations the proxy tries, in order.
		wantTunnels []string
		// wantCorrelation is the ate.dns.correlation value counted, "" for none.
		wantCorrelation string
	}{
		{name: "fake IPv4 address", names: names, dialed: fake, wantTunnels: []string{"db.example.com:5432"}, wantCorrelation: ateattr.DNSCorrelationHit},
		{name: "fake IPv6 address", names: names, dialed: fake6, wantTunnels: []string{"db.example.com:5432"}, wantCorrelation: ateattr.DNSCorrelationHit},
		{name: "fake IPv4 address that belongs to no name", names: names, dialed: unused, wantTunnels: []string{unused}, wantCorrelation: ateattr.DNSCorrelationMiss},
		{name: "fake IPv6 address that belongs to no name", names: names, dialed: unused6, wantTunnels: []string{unused6}, wantCorrelation: ateattr.DNSCorrelationMiss},
		{name: "real address", names: names, dialed: "93.184.216.34:443", wantTunnels: []string{"93.184.216.34:443"}},
		{name: "address in the fake range without a table", dialed: fake, wantTunnels: []string{fake}},
		{name: "IPv6 address in the fake range without a table", dialed: fake6, wantTunnels: []string{fake6}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("ateworker-gvisor")
			egress, err := New(func(net.Conn) (string, error) { return tc.dialed, nil }, WithMeter(meter))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })
			if _, err := egress.Bind(testActorUID, tc.names); err != nil {
				t.Fatal(err)
			}
			tunnels := make(chan string, 2)
			upstream, gateway := net.Pipe()
			defer gateway.Close()
			dialer := tunnelDialerFunc(func(_ context.Context, destination string) (net.Conn, error) {
				tunnels <- destination
				if _, _, err := net.SplitHostPort(destination); err != nil {
					return nil, err
				}
				return upstream, nil
			})
			if err := egress.Activate(testActorUID, dialer, fakeActorCertificateSource{}, time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}

			actor, proxy := net.Pipe()
			defer actor.Close()
			egress.handle(proxy, egress.active[testActorUID])

			for _, want := range tc.wantTunnels {
				if got := receiveWithin(t, tunnels, "tunnel to open"); got != want {
					t.Fatalf("tunnel opened to %q, want %q", got, want)
				}
			}
			// The actor's connection closes when the proxy is done with it, so
			// one more attempt would be in the channel by then.
			_ = gateway.Close()
			if err := actor.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			_, _ = actor.Read(make([]byte, 1))
			select {
			case got := <-tunnels:
				t.Fatalf("one more tunnel opened to %q, want none", got)
			default:
			}

			want := map[string]int64{}
			if tc.wantCorrelation != "" {
				want[tc.wantCorrelation] = 1
			}
			if diff := cmp.Diff(want, collectCorrelations(t, reader)); diff != "" {
				t.Errorf("%s (-want +got):\n%s", correlationsMetric, diff)
			}
		})
	}
}
