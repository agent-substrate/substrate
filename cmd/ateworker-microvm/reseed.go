//go:build linux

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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// reseedTimeout bounds the whole reseed, across attempts. It needs to cover a whole
// resume wave, not a single quiet guest.
const reseedTimeout = 60 * time.Second

// A restored guest sometimes leaves a reseed request unanswered for seconds while a
// new connection answers at once. A healthy guest answers in milliseconds, so each
// attempt is short and every attempt after the first goes out on a fresh connection.
// TODO(#4349): find why the existing connection stalls, then revisit this retry.
const (
	reseedAttemptTimeout = 1500 * time.Millisecond
	// The least time between attempts, so one that fails at once (a transport error,
	// a refused dial) doesn't turn the budget into a busy loop.
	reseedRetryPause = 100 * time.Millisecond
)

// agentReseeder is the part of *agentConn that reseedGuestCRNG uses, so tests
// can fake it.
type agentReseeder interface {
	ReseedRandomDev(ctx context.Context, data []byte) error
	Close() error
}

// agentDialer returns a dial func for fresh connections to the agent at vsockPath. A
// guest found stopped while dialing ends in errGuestStopped (see dialAgentRetry).
func agentDialer(vsockPath string) func(context.Context) (*agentConn, error) {
	return func(ctx context.Context) (*agentConn, error) {
		return dialAgentRetry(ctx, vsockPath, reseedAttemptTimeout)
	}
}

// Outcomes of one reseed attempt, as logged.
const (
	reseedOutcomeOK        = "ok"
	reseedOutcomeTimeout   = "timeout"
	reseedOutcomeError     = "error"
	reseedOutcomeDialError = "dial_error"
	reseedOutcomeCanceled  = "canceled"
)

// reseedGuestCRNG mixes fresh, per-restore entropy into the restored guest's kernel
// CRNG through the kata-agent (see the call site in restoreMemoryFidelity for why a restore
// needs this). The nonce is a throwaway; its only job is to differ between restores so
// that clones of one snapshot diverge instead of producing identical randomness.
// Attempt 1 uses ac, and retries dial fresh connections with dial. It returns the
// connection that answered, which the caller keeps for log forwarding and guest stats:
// ac, or a fresh connection after closing ac. On error ac stays open. actorUID only
// labels the log lines.
func reseedGuestCRNG[C agentReseeder](ctx context.Context, actorUID string, ac C, dial func(context.Context) (C, error)) (C, error) {
	nonce, err := newReseedNonce()
	if err != nil {
		var zero C
		return zero, err
	}
	return reseedWithRetries(ctx, actorUID, ac, dial, nonce)
}

// reseedWithRetries sends nonce in attempts of at most reseedAttemptTimeout each until
// one succeeds, the agent returns an error status, or reseedTimeout runs out. Attempt 1
// uses first. Every later attempt dials a fresh connection inside its own
// reseedAttemptTimeout and closes it if the attempt fails. Only timeouts and dial or
// transport errors are retried. It returns the connection that answered, closing first
// if a fresh connection answered. On error first stays open. Re-sending is safe: more
// entropy can't weaken the CRNG, and a late answer to an abandoned attempt is ignored.
func reseedWithRetries[C agentReseeder](ctx context.Context, actorUID string, first C, dial func(context.Context) (C, error), nonce []byte) (C, error) {
	var zero C
	bctx, cancel := context.WithTimeout(ctx, reseedTimeout)
	defer cancel()
	start := time.Now()
	for attempt := 1; ; attempt++ {
		sent := time.Now()
		ac, outcome, err := reseedAttempt(bctx, attempt, first, dial, nonce)
		took := time.Since(sent)
		if err == nil {
			slog.InfoContext(ctx, "Guest CRNG reseeded", slog.String("id", actorUID),
				slog.Int("attempts", attempt), slog.Duration("total", time.Since(start)))
			if attempt > 1 {
				_ = first.Close()
			}
			return ac, nil
		}
		slog.InfoContext(ctx, "Guest CRNG reseed attempt failed", slog.String("id", actorUID),
			slog.Int("attempt", attempt), slog.Duration("took", took), slog.String("outcome", outcome), slog.Any("err", err))
		switch {
		case ctx.Err() != nil:
			// The caller gave up.
			return zero, errors.Join(ctx.Err(), err)
		case errors.Is(err, errGuestStopped):
			// The VMM is gone, so no later attempt can succeed. Wrapped with %v so the
			// caller still sees a retryable error, as before (see restoreGuestReadyError).
			return zero, fmt.Errorf("guest stopped during the CRNG reseed: %v", err)
		case isAgentStatusError(err):
			// The agent answered with an error status; fail at once like a single call.
			return zero, err
		}
		if took < reseedRetryPause {
			select {
			case <-bctx.Done():
			case <-time.After(reseedRetryPause - took):
			}
		}
		if ctx.Err() != nil {
			return zero, errors.Join(ctx.Err(), err)
		}
		if bctx.Err() != nil {
			err = errors.Join(bctx.Err(), err)
			slog.WarnContext(ctx, "Guest CRNG reseed gave up", slog.String("id", actorUID),
				slog.Int("attempts", attempt), slog.Duration("total", time.Since(start)), slog.Any("err", err))
			return zero, fmt.Errorf("no successful answer in %v over %d attempts: %w", reseedTimeout, attempt, err)
		}
	}
}

// reseedAttempt makes one attempt, bounded by reseedAttemptTimeout and by ctx: on first
// for attempt 1, otherwise on a connection it dials. It returns the connection that
// answered, and closes a dialed one if the attempt fails.
func reseedAttempt[C agentReseeder](ctx context.Context, attempt int, first C,
	dial func(context.Context) (C, error), nonce []byte) (C, string, error) {
	var zero C
	actx, cancel := context.WithTimeout(ctx, reseedAttemptTimeout)
	defer cancel()
	r := first
	if attempt > 1 {
		c, err := dial(actx)
		if err != nil {
			return zero, attemptOutcome(ctx, actx, reseedOutcomeDialError), fmt.Errorf("dialing a fresh kata-agent connection: %w", err)
		}
		r = c
	}
	if err := r.ReseedRandomDev(actx, nonce); err != nil {
		if attempt > 1 {
			_ = r.Close()
		}
		return zero, attemptOutcome(ctx, actx, reseedOutcomeError), err
	}
	return r, reseedOutcomeOK, nil
}

// isAgentStatusError reports whether err carries an error status from the agent.
// DeadlineExceeded is left out: ttrpc sends the attempt's deadline to the agent, so
// the agent can end a stalled call with that status before the attempt's own
// timeout fires, and a stall is retried.
func isAgentStatusError(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	return ok && st.Code() != codes.DeadlineExceeded
}

// attemptOutcome names a failed attempt: canceled when the caller's ctx was canceled,
// timeout when the attempt's deadline (or the budget) passed, otherwise failed.
func attemptOutcome(ctx, actx context.Context, failed string) string {
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return reseedOutcomeCanceled
	case actx.Err() != nil:
		return reseedOutcomeTimeout
	default:
		return failed
	}
}
