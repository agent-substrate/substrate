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

package storage

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const retryJitterMax = 5 * time.Millisecond

type retryPolicy struct {
	maxConflict int
	contention  bool
	noRoom      bool
	sleep       func(context.Context, time.Duration) error
}

type retryCounts struct {
	conflict   int
	contention int
	noRoom     int
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// next reports whether to retry after err, updating per-reason counters, and
// returns the wait duration (plus small random jitter) before the next attempt.
// Only ResumeActor uses contention and noRoom.
func (p retryPolicy) next(err error, counts *retryCounts, resume bool) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	msg := err.Error()
	jitter := time.Duration(rand.Float64() * float64(retryJitterMax))
	// Returned by CSI volume pool contention during first resume.
	if strings.Contains(msg, "concurrency contention") {
		if !resume || !p.contention {
			return 0, false
		}
		counts.contention++
		return min(50*time.Millisecond<<min(counts.contention-1, 5), time.Second) + jitter, true
	}
	if status.Code(err) == codes.Aborted &&
		(strings.Contains(msg, "please retry") || strings.Contains(msg, "another operation is in progress")) {
		counts.conflict++
		if counts.conflict <= p.maxConflict {
			return min(time.Duration(200*counts.conflict)*time.Millisecond, 3*time.Second) + jitter, true
		}
		return 0, false
	}
	if !resume {
		return 0, false
	}
	if p.noRoom && status.Code(err) == codes.ResourceExhausted && strings.Contains(msg, "no worker has room") {
		counts.noRoom++
		return time.Second + jitter, true
	}
	return 0, false
}

// do calls fn until it succeeds, the policy stops retrying, or ctx ends.
func (p retryPolicy) do(ctx context.Context, resume bool, fn func() error) error {
	sleepFn := p.sleep
	if sleepFn == nil {
		sleepFn = defaultSleep
	}
	var counts retryCounts
	for {
		err := fn()
		wait, ok := p.next(err, &counts, resume)
		if !ok {
			return err
		}
		if sleepErr := sleepFn(ctx, wait); sleepErr != nil {
			return err
		}
	}
}
