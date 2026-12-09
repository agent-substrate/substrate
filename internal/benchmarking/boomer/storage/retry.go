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
	"strings"
	"time"

	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retryPolicy struct {
	maxConflict int
	contention  bool
	noRoom      bool
	sleep       func(context.Context, time.Duration) error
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

// next reports whether to retry after err on the given attempt (1 for the
// first retry), and how long to wait first. Only ResumeActor uses contention
// and noRoom.
func (p retryPolicy) next(err error, attempt int, resume bool) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	if status.Code(err) == codes.Aborted && !boomerutil.IsCrashed(err) {
		if attempt <= p.maxConflict {
			return min(time.Duration(200*attempt)*time.Millisecond, 3*time.Second), true
		}
		return 0, false
	}
	if !resume {
		return 0, false
	}
	if p.noRoom && status.Code(err) == codes.ResourceExhausted && strings.Contains(err.Error(), "no worker has room") {
		return time.Second, true
	}
	if p.contention && strings.Contains(err.Error(), "concurrency contention") {
		return min(50*time.Millisecond<<min(attempt-1, 5), time.Second), true
	}
	return 0, false
}

// do calls fn until it succeeds, the policy stops retrying, or ctx ends.
func (p retryPolicy) do(ctx context.Context, resume bool, fn func() error) error {
	sleepFn := p.sleep
	if sleepFn == nil {
		sleepFn = defaultSleep
	}
	for attempt := 1; ; attempt++ {
		err := fn()
		wait, ok := p.next(err, attempt, resume)
		if !ok {
			return err
		}
		if sleepErr := sleepFn(ctx, wait); sleepErr != nil {
			return err
		}
	}
}
