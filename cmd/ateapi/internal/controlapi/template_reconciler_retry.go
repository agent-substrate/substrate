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

package controlapi

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/util/workqueue"
)

const (
	// goldenRetryBaseDelay and goldenRetryMaxDelay are the default bounds of
	// each template's exponential backoff after a failed pass.
	goldenRetryBaseDelay = 5 * time.Second
	goldenRetryMaxDelay  = 5 * time.Minute

	// maxGoldenResumeFailures is how many golden resumes may fail, for
	// reasons other than capacity or contention and with no successful pass
	// in between, before the golden snapshot fails.
	maxGoldenResumeFailures = 6

	reasonGoldenActorResumeFailed = "GoldenActorResumeFailed"
)

// newTemplateQueue returns the reconciler's work queue. A failed pass usually
// means a golden actor that didn't come up, so retries start at seconds.
func (r *ActorTemplateReconciler) newTemplateQueue() workqueue.TypedRateLimitingInterface[resources.ActorTemplateRef] {
	return workqueue.NewTypedRateLimitingQueue(r.newTemplateRateLimiter())
}

// newTemplateRateLimiter doubles each template's retry delay from
// retryBaseDelay up to retryMaxDelay.
func (r *ActorTemplateReconciler) newTemplateRateLimiter() workqueue.TypedRateLimiter[resources.ActorTemplateRef] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[resources.ActorTemplateRef](r.retryBaseDelay, r.retryMaxDelay)
}

// backingOff reports whether ref failed its last pass and waits for its
// rate-limited retry. resync must not add it again: q.Add would bypass the
// backoff and retry the template every resync interval.
func backingOff(q workqueue.TypedRateLimitingInterface[resources.ActorTemplateRef], ref resources.ActorTemplateRef) bool {
	return q.NumRequeues(ref) > 0
}

// templatesInFlight is the set of templates a worker is reconciling. resync
// must not add one: an Add during a pass makes the queue run it again as soon
// as the pass ends, on top of the retry the failed pass schedules.
type templatesInFlight struct {
	mu sync.Mutex
	m  map[resources.ActorTemplateRef]struct{}
}

func (s *templatesInFlight) begin(ref resources.ActorTemplateRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = make(map[resources.ActorTemplateRef]struct{})
	}
	s.m[ref] = struct{}{}
}

func (s *templatesInFlight) end(ref resources.ActorTemplateRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, ref)
}

func (s *templatesInFlight) has(ref resources.ActorTemplateRef) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[ref]
	return ok
}

// goldenResumeFailures counts, per template, the golden resumes that failed
// with no successful pass in between. Entries are keyed by name and record the template uid, so a
// template created again under the same name starts from zero. The leader
// clears them at the start of each term.
type goldenResumeFailures struct {
	mu sync.Mutex
	m  map[resources.ActorTemplateRef]goldenResumeEntry
}

type goldenResumeEntry struct {
	uid string
	n   int
	// recreated is set when a pass finds another uid than the last pass.
	recreated bool
}

// observe records that a pass is reconciling the template with uid under
// ref. A different uid than the recorded one restarts the count.
func (f *goldenResumeFailures) observe(ref resources.ActorTemplateRef, uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.m == nil {
		f.m = make(map[resources.ActorTemplateRef]goldenResumeEntry)
	}
	e, ok := f.m[ref]
	if !ok || e.uid != uid {
		f.m[ref] = goldenResumeEntry{uid: uid, recreated: ok}
	}
}

// takeRecreated reports whether the last observe under ref found a new uid,
// and clears the flag.
func (f *goldenResumeFailures) takeRecreated(ref resources.ActorTemplateRef) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.m[ref]
	if !ok || !e.recreated {
		return false
	}
	e.recreated = false
	f.m[ref] = e
	return true
}

// recreated reports whether the last pass under ref reconciled a template
// other than the one with uid: it was deleted and created again.
func (f *goldenResumeFailures) recreated(ref resources.ActorTemplateRef, uid string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.m[ref]
	return ok && e.uid != uid
}

// record counts a failed ResumeActor for ref and returns the count, or 0 when
// err doesn't count: capacity, contention and cancellation clear up without
// any change to the template.
func (f *goldenResumeFailures) record(ref resources.ActorTemplateRef, err error) int {
	if !countsAsGoldenResumeFailure(err) {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.m == nil {
		f.m = make(map[resources.ActorTemplateRef]goldenResumeEntry)
	}
	e := f.m[ref]
	e.n++
	f.m[ref] = e
	return e.n
}

// reset forgets ref's failures, after a pass that didn't fail.
func (f *goldenResumeFailures) reset(ref resources.ActorTemplateRef) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.m, ref)
}

// clear forgets every template's failures, at the start of a leadership term.
func (f *goldenResumeFailures) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m = nil
}

// skipInResync reports whether resync must skip ref because its pass is
// running or it waits for its retry. A template created again under the same
// name (another uid) loses the old backoff and count, and is not skipped.
func (r *ActorTemplateReconciler) skipInResync(q workqueue.TypedRateLimitingInterface[resources.ActorTemplateRef], ref resources.ActorTemplateRef, uid string) bool {
	if r.inFlight.has(ref) {
		return true
	}
	if !backingOff(q, ref) {
		return false
	}
	if !r.resumeFailures.recreated(ref, uid) {
		return true
	}
	q.Forget(ref)
	r.resumeFailures.reset(ref)
	return false
}

// countsAsGoldenResumeFailure reports whether a ResumeActor error counts
// toward maxGoldenResumeFailures. ResourceExhausted, Unavailable, Aborted and
// cancellation don't. Errors from atelet arrive as wrapped gRPC status
// errors, so both kinds are checked.
func countsAsGoldenResumeFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if transientResumeCode(apierror.Code(err)) {
		return false
	}
	if s, ok := status.FromError(err); ok && transientResumeCode(s.Code()) {
		return false
	}
	return true
}

func transientResumeCode(c codes.Code) bool {
	switch c {
	case codes.ResourceExhausted, codes.Unavailable, codes.Aborted, codes.Canceled:
		return true
	}
	return false
}
