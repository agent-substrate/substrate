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
	"fmt"
	"time"

	"go.ate.dev/substrate/internal/ateattr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	requestsMetric      = "ateapi.tokenreview.requests"
	durationMetric      = "ateapi.tokenreview.duration"
	cacheRequestsMetric = "ateapi.tokenreview.cache.requests"
)

// durationBuckets run from an in-cluster API round trip to reviewTimeout.
var durationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// reviewMetrics records TokenReview outcomes. The attribute sets are fixed,
// so it builds each option slice once and recording allocates nothing.
type reviewMetrics struct {
	requests metric.Int64Counter
	duration metric.Float64Histogram
	cache    metric.Int64Counter

	results   map[string]resultOptions
	cacheHit  []metric.AddOption
	cacheMiss []metric.AddOption
}

// resultOptions label a measurement with one TokenReview result.
type resultOptions struct {
	add    []metric.AddOption
	record []metric.RecordOption
}

func newReviewMetrics(meter metric.Meter) (*reviewMetrics, error) {
	requests, err := meter.Int64Counter(
		requestsMetric,
		metric.WithUnit("{request}"),
		metric.WithDescription("Number of TokenReviews for the cluster's ServiceAccount tokens, by result."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", requestsMetric, err)
	}
	duration, err := meter.Float64Histogram(
		durationMetric,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of TokenReview calls to the Kubernetes API server, by result."),
		metric.WithExplicitBucketBoundaries(durationBuckets...),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s histogram: %w", durationMetric, err)
	}
	cache, err := meter.Int64Counter(
		cacheRequestsMetric,
		metric.WithUnit("{request}"),
		metric.WithDescription("Number of TokenReview result cache lookups, by hit or miss."),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s counter: %w", cacheRequestsMetric, err)
	}
	m := &reviewMetrics{
		requests:  requests,
		duration:  duration,
		cache:     cache,
		results:   make(map[string]resultOptions),
		cacheHit:  []metric.AddOption{metric.WithAttributeSet(attribute.NewSet(ateattr.TokenReviewCacheResultKey.String(ateattr.TokenReviewCacheHit)))},
		cacheMiss: []metric.AddOption{metric.WithAttributeSet(attribute.NewSet(ateattr.TokenReviewCacheResultKey.String(ateattr.TokenReviewCacheMiss)))},
	}
	for _, result := range []string{
		ateattr.TokenReviewResultAccepted,
		ateattr.TokenReviewResultRejected,
		ateattr.TokenReviewResultError,
		ateattr.TokenReviewResultRateLimited,
		ateattr.TokenReviewResultInFlightFull,
	} {
		opt := metric.WithAttributeSet(attribute.NewSet(ateattr.TokenReviewResultKey.String(result)))
		m.results[result] = resultOptions{add: []metric.AddOption{opt}, record: []metric.RecordOption{opt}}
	}
	return m, nil
}

// recordReview counts one review with result.
func (m *reviewMetrics) recordReview(ctx context.Context, result string) {
	m.requests.Add(ctx, 1, m.results[result].add...)
}

// recordCall counts one review the API server was asked for, and its
// duration since start.
func (m *reviewMetrics) recordCall(ctx context.Context, result string, start time.Time) {
	m.recordReview(ctx, result)
	m.duration.Record(ctx, time.Since(start).Seconds(), m.results[result].record...)
}

// recordCache counts one result cache lookup.
func (m *reviewMetrics) recordCache(ctx context.Context, hit bool) {
	opts := m.cacheMiss
	if hit {
		opts = m.cacheHit
	}
	m.cache.Add(ctx, 1, opts...)
}
