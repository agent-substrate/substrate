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

package apiauthn

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"testing/synctest"

	"go.ate.dev/substrate/internal/ateattr"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
)

// series is one datapoint: the instrument and its label value. A counter
// datapoint holds its sum, a histogram datapoint its count.
type series struct {
	metric string
	label  string
}

// collect reads every TokenReview datapoint from reader and checks each
// instrument's unit and kind.
func collect(t *testing.T, reader *sdkmetric.ManualReader) map[series]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	got := make(map[series]int64)
	label := func(set attribute.Set, key attribute.Key) string {
		if set.Len() != 1 {
			t.Errorf("attributes = %v, want only %s", set.ToSlice(), key)
		}
		v, _ := set.Value(key)
		return v.AsString()
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case requestsMetric, cacheRequestsMetric:
				key := ateattr.TokenReviewResultKey
				if m.Name == cacheRequestsMetric {
					key = ateattr.TokenReviewCacheResultKey
				}
				if m.Unit != "{request}" {
					t.Errorf("%s unit = %q, want {request}", m.Name, m.Unit)
				}
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok || !sum.IsMonotonic {
					t.Fatalf("%s data = %T, want a monotonic Sum[int64]", m.Name, m.Data)
				}
				for _, dp := range sum.DataPoints {
					got[series{m.Name, label(dp.Attributes, key)}] += dp.Value
				}
			case durationMetric:
				if m.Unit != "s" {
					t.Errorf("%s unit = %q, want s", m.Name, m.Unit)
				}
				hist, ok := m.Data.(metricdata.Histogram[float64])
				if !ok {
					t.Fatalf("%s data = %T, want Histogram[float64]", m.Name, m.Data)
				}
				for _, dp := range hist.DataPoints {
					if len(dp.Bounds) != len(durationBuckets) {
						t.Errorf("%s bounds = %v, want %v", m.Name, dp.Bounds, durationBuckets)
					}
					got[series{m.Name, label(dp.Attributes, ateattr.TokenReviewResultKey)}] += int64(dp.Count)
				}
			default:
				t.Errorf("unexpected instrument %s", m.Name)
			}
		}
	}
	return got
}

func TestTokenReviewMetrics(t *testing.T) {
	const zed = "system:serviceaccount:team-a:zed"
	review := func(result string) series { return series{requestsMetric, result} }
	duration := func(result string) series { return series{durationMetric, result} }
	cacheHit := series{cacheRequestsMetric, ateattr.TokenReviewCacheHit}
	cacheMiss := series{cacheRequestsMetric, ateattr.TokenReviewCacheMiss}

	tests := []struct {
		name string
		run  func(t *testing.T, c *fakeCluster, expect func(token string, want codes.Code))
		want map[series]int64
	}{
		{
			name: "accepted, then a cache hit",
			run: func(t *testing.T, c *fakeCluster, expect func(string, codes.Code)) {
				token := c.mint(clusterIssuer, zed, "")
				expect(token, codes.OK)
				expect(token, codes.OK)
			},
			want: map[series]int64{
				review(ateattr.TokenReviewResultAccepted):   1,
				duration(ateattr.TokenReviewResultAccepted): 1,
				cacheMiss: 1,
				cacheHit:  1,
			},
		},
		{
			name: "rejected",
			run: func(t *testing.T, c *fakeCluster, expect func(string, codes.Code)) {
				token := c.mint(clusterIssuer, zed, "")
				c.deleteServiceAccount("team-a", "zed")
				expect(token, codes.Unauthenticated)
			},
			want: map[series]int64{
				review(ateattr.TokenReviewResultRejected):   1,
				duration(ateattr.TokenReviewResultRejected): 1,
				cacheMiss: 1,
			},
		},
		{
			name: "error",
			run: func(t *testing.T, c *fakeCluster, expect func(string, codes.Code)) {
				c.err = errors.New("connection refused")
				expect(c.mint(clusterIssuer, zed, ""), codes.Unavailable)
			},
			want: map[series]int64{
				review(ateattr.TokenReviewResultError):   1,
				duration(ateattr.TokenReviewResultError): 1,
				cacheMiss:                                1,
			},
		},
		{
			name: "rate limited",
			run: func(t *testing.T, c *fakeCluster, expect func(string, codes.Code)) {
				for range namespaceReviewBurst {
					expect(c.mint(clusterIssuer, zed, ""), codes.OK)
				}
				expect(c.mint(clusterIssuer, zed, ""), codes.Unavailable)
			},
			want: map[series]int64{
				review(ateattr.TokenReviewResultAccepted):    namespaceReviewBurst,
				duration(ateattr.TokenReviewResultAccepted):  namespaceReviewBurst,
				review(ateattr.TokenReviewResultRateLimited): 1,
				cacheMiss: namespaceReviewBurst + 1,
			},
		},
		{
			name: "no ServiceAccount subject",
			run: func(t *testing.T, c *fakeCluster, expect func(string, codes.Code)) {
				expect(c.mint(clusterIssuer, "alice@example.com", ""), codes.Unauthenticated)
			},
			want: map[series]int64{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// synctest's fake clock keeps the rate limiter from refilling
			// between calls.
			synctest.Test(t, func(t *testing.T) {
				c := newFakeCluster()
				c.createServiceAccount("team-a", "zed")
				reader := sdkmetric.NewManualReader()
				auth := c.meteredAuthenticator(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("ateapi"))
				tt.run(t, c, func(token string, want codes.Code) {
					t.Helper()
					if got := authCode(t.Context(), auth, token); got != want {
						t.Fatalf("authenticate = %v, want %v", got, want)
					}
				})
				if got := collect(t, reader); !maps.Equal(got, tt.want) {
					t.Errorf("metrics = %v, want %v", got, tt.want)
				}
			})
		})
	}
}

func TestTokenReviewMetricsInFlightFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newFakeCluster()
		c.block = make(chan struct{})
		reader := sdkmetric.NewManualReader()
		auth := c.meteredAuthenticator(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("ateapi"))
		var tokens []string
		for i := range maxInFlightReviews + 1 {
			namespace := fmt.Sprintf("ns-%d", i)
			c.createServiceAccount(namespace, "zed")
			tokens = append(tokens, c.mint(clusterIssuer, "system:serviceaccount:"+namespace+":zed", ""))
		}
		var wg sync.WaitGroup
		for _, token := range tokens[:maxInFlightReviews] {
			wg.Go(func() { authCode(t.Context(), auth, token) })
		}
		synctest.Wait()
		if got := authCode(t.Context(), auth, tokens[maxInFlightReviews]); got != codes.Unavailable {
			t.Fatalf("authenticate with every review in flight = %v, want Unavailable", got)
		}
		close(c.block)
		wg.Wait()

		want := map[series]int64{
			{requestsMetric, ateattr.TokenReviewResultAccepted}:     maxInFlightReviews,
			{durationMetric, ateattr.TokenReviewResultAccepted}:     maxInFlightReviews,
			{requestsMetric, ateattr.TokenReviewResultInFlightFull}: 1,
			{cacheRequestsMetric, ateattr.TokenReviewCacheMiss}:     maxInFlightReviews + 1,
		}
		if got := collect(t, reader); !maps.Equal(got, want) {
			t.Errorf("metrics = %v, want %v", got, want)
		}
	})
}
