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

// Package sweperf implements the boomer-Go implementation of the
// SweperfUser locust test. Each user creates an actor from a SWE-bench workload
// template and drives it through a trajectory of steps that are partitioned into
// cycles. Once the trajectory is done the actor is deleted and a fresh one is
// created to run it again. This is workload-agnostic and can be used to benchmark any SWE-bench
// workload by providing the appropriate template and dynamic configuration.

package sweperf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mathrand "math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// templateNS is the namespace holding the actor templates this workload
// instantiates from.
const (
	templateNS = "benchmark-workloads"
)

// Defaults for a sweperf session, used when neither the dynamic config nor the
// environment supplies a value.
const (
	sweperfUserClass         = "SweperfUser"
	defaultSweperfTemplate   = "sweperf-astropy-7336"
	defaultSweperfTotalSteps = 21
	defaultSweperfNumCycles  = 4
	// defaultSweperfPollInterval trades CycleCEL-to-ack accuracy against
	// /status load on the router; sympy cycles take roughly 1.5-15s.
	defaultSweperfPollInterval = 100 * time.Millisecond

	// Same initial backoff as agentsession's wake retry and glutton's spawn
	// retry; the cap is higher because sweperf users wait for room much longer.
	resumeRetryInitialBackoff = 50 * time.Millisecond
	resumeRetryMaxBackoff     = 4 * time.Second
	resumeRetryJitterFraction = 0.1
)

// Derived rows: each spans more than one call, hence the actor method.
// Task-dependent rows (ResumeToFirstExec, CycleCEL, TaskCEL, TaskWallClock
// and Workload_Cycle_<n>) are suffixed with the template name in multi-task
// runs via taskMetric.
const (
	resumeWithRetryMetric   = "ResumeWithRetry"
	resumeRetryGiveUpMetric = "ResumeRetryGiveUp"
	// resumeActorRefusedMetric is the grpc row for ResumeActor attempts the
	// fleet had no room for that were retried within the budget.
	resumeActorRefusedMetric = "ResumeActorRefused"
	resumeToFirstExecMetric  = "ResumeToFirstExec"
	cycleCELMetric           = "CycleCEL"
	taskCELMetric            = "TaskCEL"
	taskWallClockMetric      = "TaskWallClock"
	// coldStartMetric spans CreateActor until the sandbox answers /status.
	coldStartMetric     = "ColdStart"
	derivedMetricMethod = "actor"
)

// init registers the sweperf user class so the boomer worker can select it by
// name and the runner can match it to the equivalent locust file.
func init() {
	userclass.Add(userclass.Entry{
		Name:       "sweperf",
		LocustFile: "sweperf.py",
		UserClass:  sweperfUserClass,
		Config:     knobsCodec,
		Init:       initSweperf,
	})
}

// taskSpec is one SWE-perf task from sweperf_tasks: its ActorTemplate name
// and the number of replay steps in its trace.
type taskSpec struct {
	Template string `json:"template"`
	Steps    int    `json:"steps"`
}

// knobs is the SweperfUser slice of the runtime config. Each zero falls
// back to the default above; the master populates the keys from the
// --sweperf-* locust flags (common/sweperf_config.py), WORKLOAD_CONFIG's
// sweperf_tasks, and the shared --lifecycle-mode flag (common/lifecycle_mode.py).
// When Tasks is set, it supersedes Template and TotalSteps.
type knobs struct {
	dynconfig.WaitTime
	// Lifecycle picks how each cycle ends: lifecycle_mode "async" (or
	// empty) sends an asynchronous SuspendActor, "sync" a synchronous one.
	// "none" and resume_mode "implicit" are refused, since every sweperf
	// cycle ends in a suspend and resumes with ResumeActor.
	dynconfig.Lifecycle
	Template       string     `json:"sweperf_template"`
	TotalSteps     int        `json:"sweperf_total_steps"`
	Tasks          []taskSpec `json:"sweperf_tasks"`
	NumCycles      int        `json:"sweperf_num_cycles"`
	PollIntervalMs int        `json:"sweperf_poll_interval_ms"`
	// ResumeRetryBudget bounds how long a cycle keeps retrying a ResumeActor
	// the fleet had no room for (ResourceExhausted or Unavailable) before giving
	// up on the cycle, with backoff from 50ms to 4s (plus up to 10% jitter). The
	// retry stops when the next wait would pass the budget, up to one backoff
	// (4.4s) early. 0 (the default) gives the resume one attempt.
	ResumeRetryBudget dynconfig.Seconds `json:"sweperf_resume_retry_budget"`
}

var knobsCodec = dynconfig.Typed[knobs]{
	Validate: func(k knobs) error {
		if err := k.WaitTime.Validate(); err != nil {
			return err
		}
		if k.Tasks != nil {
			if len(k.Tasks) == 0 {
				return fmt.Errorf("sweperf_tasks cannot be empty")
			}
			seen := make(map[string]bool, len(k.Tasks))
			for i, t := range k.Tasks {
				if strings.TrimSpace(t.Template) == "" {
					return fmt.Errorf("sweperf_tasks[%d]: template cannot be empty", i)
				}
				if t.Steps <= 0 {
					return fmt.Errorf("sweperf_tasks[%d] (%s): steps must be positive: %d", i, t.Template, t.Steps)
				}
				if seen[t.Template] {
					return fmt.Errorf("sweperf_tasks: duplicate template %q", t.Template)
				}
				seen[t.Template] = true
			}
		}
		if k.TotalSteps < 0 {
			return fmt.Errorf("sweperf_total_steps cannot be negative: %d", k.TotalSteps)
		}
		if k.NumCycles < 0 {
			return fmt.Errorf("sweperf_num_cycles cannot be negative: %d", k.NumCycles)
		}
		if k.PollIntervalMs < 0 {
			return fmt.Errorf("sweperf_poll_interval_ms cannot be negative: %d", k.PollIntervalMs)
		}
		if k.ResumeRetryBudget < 0 {
			return fmt.Errorf("sweperf_resume_retry_budget cannot be negative: %v", k.ResumeRetryBudget)
		}
		if err := k.Lifecycle.Validate(); err != nil {
			return err
		}
		if k.LifecycleMode == dynconfig.LifecycleModeNone {
			return fmt.Errorf("sweperf does not support lifecycle_mode %q: every cycle ends in a suspend", k.LifecycleMode)
		}
		if k.ResumeMode == dynconfig.ResumeModeImplicit {
			return fmt.Errorf("sweperf does not support resume_mode %q: it resumes with ResumeActor", k.ResumeMode)
		}
		return nil
	},
}

// chunk partitions totalSteps instructions into numCycles slices.
type chunk struct {
	start int
	end   int
}

// generateDynamicChunks splits totalSteps into numCycles contiguous chunks.
// The remainder is spread over the earliest cycles, so chunk lengths differ by
// at most one.
func generateDynamicChunks(totalSteps int, numCycles int) []chunk {
	if numCycles <= 1 {
		return []chunk{{0, totalSteps}}
	}
	if totalSteps < 1 {
		totalSteps = 1
	}
	if numCycles > totalSteps {
		numCycles = totalSteps
	}
	baseChunk := totalSteps / numCycles
	remainder := totalSteps % numCycles

	chunks := make([]chunk, 0, numCycles)
	currentStart := 0
	for i := 0; i < numCycles; i++ {
		extra := 0
		if i < remainder {
			extra = 1
		}
		currentEnd := currentStart + baseChunk + extra
		chunks = append(chunks, chunk{currentStart, currentEnd})
		currentStart = currentEnd
	}
	return chunks
}

// initSweperf creates a runtime tied to cfg and returns a boomer-compatible
// task function plus a shutdown hook the caller should run before exit (it
// deletes every actor this worker created).
func initSweperf(cfg *userclass.Config) (taskFn func(), shutdown func(context.Context)) {
	if cfg.Tracer == nil {
		cfg.Tracer = otel.Tracer("substrate-boomer/sweperf")
	}

	rt := newSweperfRuntime(cfg)
	return rt.iterate, rt.shutdown
}

// newSweperfRuntime returns a runtime whose run context lives until shutdown.
func newSweperfRuntime(cfg *userclass.Config) *sweperfRuntime {
	ctx, cancel := context.WithCancel(context.Background())
	return &sweperfRuntime{
		cfg:           cfg,
		runCtx:        ctx,
		cancelRun:     cancel,
		shutdownSlots: make(chan struct{}, shutdownConcurrency),
	}
}

// sweperfRuntime is the per-worker state shared by every boomer goroutine.
// Each goroutine keeps its own session in users, keyed by goroutine ID,
// because boomer offers no per-VU context.
type sweperfRuntime struct {
	cfg   *userclass.Config
	users sync.Map // goroutineID -> *sweperfUser
	// runCtx carries every startup and cycle; shutdown cancels it so a slow
	// liveness poll or cycle does not hold up teardown.
	runCtx    context.Context
	cancelRun context.CancelFunc
	// mu orders enter against shutdown, so no Add on inflight or running can
	// race the Wait calls in shutdown.
	mu sync.Mutex
	// stopping is set once by shutdown, under mu, and never cleared.
	stopping bool
	// inflight counts iterations still in startup or a cycle. An iteration
	// leaves inflight before starting a detached delete, so shutdown can
	// begin sweeping once canceled cycles return.
	inflight sync.WaitGroup
	// running counts iterations until runCycle returns, including detached
	// deletes. shutdown waits on running after the sweep.
	running sync.WaitGroup
	// atespaceReady is set once CreateAtespace succeeds, so later actors skip
	// it. Cleared when CreateActor reports the atespace missing, so the next
	// start recreates it.
	atespaceReady atomic.Bool
	// deleteRetries counts DeleteActor attempts that failed and were retried;
	// deleteFailures counts actors given up on, which are leaked.
	deleteRetries  atomic.Int64
	deleteFailures atomic.Int64
	// shutdownSlots bounds the DeleteActor calls in flight once shutdown has
	// begun, from the sweep and from iterations still running alike.
	shutdownSlots chan struct{}
	// liveActors counts actors this worker created and has not deleted, for
	// the shutdown summary. It misses an actor whose CreateActor failed on
	// this side but went through on the server.
	liveActors atomic.Int64
	// nextTask assigns tasks from sweperf_tasks in round-robin across new
	// sessions so users spread evenly across the configured task list.
	nextTask atomic.Uint64
}

// enter registers an iterate call with inflight and running, or reports false
// once shutdown has begun. A true result must be paired with runCycle.
func (r *sweperfRuntime) enter() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return false
	}
	r.inflight.Add(1)
	r.running.Add(1)
	return true
}

// teardownTimeout bounds one CreateActor or DeleteActor call made when the run
// context may already be canceled. A var so tests can shorten it.
var teardownTimeout = 30 * time.Second

// DeleteActor answers Aborted when it cannot take the actor's lease or its
// update conflicts. deleteWithRetry retries that, and Unavailable and
// DeadlineExceeded, with backoff for up to deleteRetryBudget. Vars so tests
// can shorten them.
var (
	deleteRetryBudget         = 60 * time.Second
	deleteRetryInitialBackoff = 100 * time.Millisecond
	deleteRetryMaxBackoff     = 2 * time.Second
)

// Stats rows for DeleteActor retries. An actor's first attempt stays on the
// DeleteActor row, so that row has at most one request per actor, which
// cluster_facts.py counts live actors from. Later attempts go on
// DeleteActorRetry: its successes reach locust, but its failures go to
// Prometheus only, so an expected Aborted does not count against the run's
// failure ratio. An actor the client gives up on is one failure on
// DeleteActorGiveUp.
const (
	deleteActorRetryMetric  = "DeleteActorRetry"
	deleteActorGiveUpMetric = "DeleteActorGiveUp"
)

// teardownCtx returns a context for a CreateActor call that outlives the run
// context, so cancellation by shutdown does not strand the actor.
func (r *sweperfRuntime) teardownCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(r.runCtx), teardownTimeout)
}

// canceled reports whether ctx was canceled, which only happens when shutdown
// cuts a call short, so the call says nothing about the system under test.
// It checks the context, not the error: gRPC returns a codes.Canceled status
// that errors.Is does not match. Timeouts are DeadlineExceeded, so teardown
// calls that run out of time are still recorded.
func canceled(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}

// resolveConfig returns the template, total step count, cycle count, and
// whether task-dependent metrics should be suffixed with the template name
// for a new session. When sweperf_tasks is configured, sessions take tasks
// in round-robin order with each task's configured step count; otherwise
// values fall back to sweperf_template, sweperf_total_steps, and built-in
// defaults.
func (r *sweperfRuntime) resolveConfig() (string, int, int, bool) {
	dyn := dynconfig.Get[knobs](r.cfg.Dyn)

	numCycles := dyn.NumCycles
	if numCycles <= 0 {
		numCycles = defaultSweperfNumCycles
	}

	if len(dyn.Tasks) > 0 {
		idx := r.nextTask.Add(1) - 1
		task := dyn.Tasks[idx%uint64(len(dyn.Tasks))]
		return task.Template, task.Steps, numCycles, len(dyn.Tasks) > 1
	}

	template := dyn.Template
	if template == "" {
		template = defaultSweperfTemplate
	}

	totalSteps := dyn.TotalSteps
	if totalSteps <= 0 {
		totalSteps = defaultSweperfTotalSteps
	}

	return template, totalSteps, numCycles, false
}

// pollInterval is the /status poll interval from dynconfig
// (--sweperf-poll-interval-ms), or the default when unset. Read per job, so a
// mid-run change applies to the next cycle.
func pollInterval(cfg *userclass.Config) time.Duration {
	if ms := dynconfig.Get[knobs](cfg.Dyn).PollIntervalMs; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return defaultSweperfPollInterval
}

// dynamicWait is the think time between cycles: a uniform draw from
// [MinWait, MaxWait), or MinWait when the range is empty.
func (r *sweperfRuntime) dynamicWait() time.Duration {
	return dynconfig.Get[knobs](r.cfg.Dyn).WaitTime.Draw()
}

// iterate is the boomer task function, one call per goroutine per iteration.
// It binds a session to the calling goroutine on first use and runs one cycle
// per call thereafter. When the trace is exhausted the session's actor is
// deleted and the goroutine is unbound, so the next call starts a fresh actor
// that runs the trajectory again. A session that fails to start is retried on
// the next iteration. Once shutdown has begun no new actor is created.
func (r *sweperfRuntime) iterate() {
	if !r.enter() {
		return
	}
	gid := boomerutil.GoroutineID()
	cycleBefore := 0
	if val, ok := r.users.Load(gid); ok {
		cycleBefore = val.(*sweperfUser).cycleIndex
	}
	r.runCycle()

	wait := r.dynamicWait()
	// Think time counts toward a task only between its cycles: this call
	// completed a cycle and the session is still bound, so it was not the last.
	if val, ok := r.users.Load(gid); ok {
		if u := val.(*sweperfUser); u.cycleIndex > cycleBefore {
			u.loopThink += wait
		}
	}
	time.Sleep(wait)
}

// runCycle is the part of iterate that shutdown tracks: it may start,
// cycle or delete an actor, excluding the think time.
func (r *sweperfRuntime) runCycle() {
	defer r.running.Done()
	releaseCycle := sync.OnceFunc(r.inflight.Done)
	defer releaseCycle()
	gid := boomerutil.GoroutineID()
	val, loaded := r.users.Load(gid)
	user, _ := val.(*sweperfUser)
	if !loaded {
		if user = r.bindUser(gid, releaseCycle); user == nil {
			return
		}
	}
	if r.runCtx.Err() != nil {
		return // shutdown began; its sweep tears the actor down
	}

	user.step(r.runCtx)

	if user.isDone() {
		if r.runCtx.Err() == nil { // a task finished as shutdown began records nothing
			user.recordTaskMetrics()
		}
		r.retireUser(gid, user, releaseCycle)
	}
}

// bindUser starts a session and publishes it for goroutine gid. It returns
// nil if the session failed to start. shutdown waits for the calling
// runCycle, so it always sees a published session.
func (r *sweperfRuntime) bindUser(gid int64, onTeardown func()) *sweperfUser {
	u, err := r.startUser(r.runCtx, onTeardown)
	if err != nil {
		return nil // startUser logged it
	}
	r.users.Store(gid, u)
	return u
}

// startUser creates an actor and blocks until its sandbox serves, so the
// caller gets a session that is ready to take cycles. Resolves the config per
// session, which lets a value changed mid-run apply to later sessions. On
// failure it tears the actor down and logs the error with the user, actor and
// template, so a failed start can be tied to its task.
func (r *sweperfRuntime) startUser(ctx context.Context, onTeardown func()) (_ *sweperfUser, err error) {
	tmpl, totalSteps, numCycles, perTask := r.resolveConfig()
	chunks := generateDynamicChunks(totalSteps, numCycles)

	u := &sweperfUser{
		cfg:            r.cfg,
		actorName:      "sb-" + uuid.NewString(),
		templateName:   tmpl,
		perTaskMetrics: perTask,
		userClass:      sweperfUserClass,
		chunks:         chunks,
		cycleIndex:     0,
		// bindUser and every cycle of this session run on this goroutine.
		userID:    boomerutil.GoroutineID(),
		taskStart: time.Now(),
	}

	slog.Info("Creating new sweperf user session",
		slog.String("actor", u.actorName),
		slog.String("template", u.templateName),
	)
	defer func() {
		if err != nil {
			slog.Warn("sweperf on_start failed; goroutine will retry next iter",
				slog.Int64("user", u.userID),
				slog.String("actor", u.actorName),
				slog.String("template", u.templateName),
				slog.String("err", err.Error()),
			)
		}
	}()

	bmetrics.UpdateUsers(u.userClass, 1)

	if !r.atespaceReady.Load() {
		if err := u.ensureAtespace(ctx); err != nil {
			bmetrics.UpdateUsers(u.userClass, -1)
			return nil, fmt.Errorf("ensureAtespace: %w", err)
		}
		r.atespaceReady.Store(true)
	}
	// CreateActor runs detached from ctx: canceled mid-call, the actor might
	// exist without this session knowing to delete it.
	createCtx, cancelCreate := r.teardownCtx()
	startupStart := time.Now()
	err = u.create(createCtx)
	cancelCreate()
	if err != nil {
		// ate-api answers FailedPrecondition when the atespace is missing.
		if status.Code(err) == codes.FailedPrecondition {
			r.atespaceReady.Store(false)
		}
		bmetrics.UpdateUsers(u.userClass, -1)
		return nil, fmt.Errorf("createActor: %w", err)
	}
	r.liveActors.Add(1)

	// poll status for liveness
	if err := u.pollLiveness(ctx); err != nil {
		// ctx may be canceled by shutdown; tear down regardless.
		// teardown also decrements the user gauge.
		if onTeardown != nil {
			onTeardown()
		}
		r.teardown(context.WithoutCancel(r.runCtx), u)
		return nil, fmt.Errorf("pollLiveness: %w", err)
	}
	u.startupDur = time.Since(startupStart)
	bmetrics.RecordSuccess(derivedMetricMethod, coldStartMetric, u.userClass, u.startupDur, 0)

	// pollLiveness left the actor running, so cycle 1's resume is a no-op.
	u.awake = true

	slog.Info("Sweperf user session is ready", slog.String("actor", u.actorName))
	return u, nil
}

// retireUser deletes the actor of a session that finished its trajectory and
// unbinds it from goroutine gid, so the next iterate starts a fresh actor. The
// final cycle leaves the actor running, and DeleteActor removes it from any
// state, so no suspend is sent first. The delete runs detached from the run
// context so shutdown cannot cut it short, and is retried as deleteWithRetry
// describes.
func (r *sweperfRuntime) retireUser(gid int64, u *sweperfUser, onDelete func()) {
	r.users.CompareAndDelete(gid, u)
	if !u.cleanedUp.CompareAndSwap(false, true) {
		return // shutdown already claimed this actor's teardown
	}
	if onDelete != nil {
		onDelete()
	}
	bmetrics.UpdateUsers(u.userClass, -1)
	if err := r.deleteWithRetry(context.WithoutCancel(r.runCtx), u); err != nil {
		return
	}
	slog.Info("Actor finished all cycles and was deleted; a new actor will run the trajectory next",
		slog.String("actor", u.actorName),
		slog.Int("cycles", len(u.chunks)),
	)
}

// inflightWaitTimeout caps how long shutdown waits for in-flight startups and
// cycles before it sweeps. Iterations already in a detached delete leave
// inflight first, so they do not hold up the sweep; shutdown waits on running
// for them after the sweep. A var so tests can shorten it.
var inflightWaitTimeout = 10 * time.Second

// shutdownConcurrency bounds how many DeleteActor calls are in flight at once
// after shutdown has begun. A slot is held for one call and released before
// the backoff, so actors that keep failing do not hold up the rest.
// boomer-worker gives the shutdown 60s, and runner.py kills boomer if it has
// not exited 90s after locust did. In the locust Deployment the pod's 30s
// termination grace period is the limit. An actor still not deleted when the
// time runs out is leaked.
const shutdownConcurrency = 64

// shutdown stops new iterations, cancels in-flight startups and cycles, waits
// up to inflightWaitTimeout for them to leave inflight, then deletes every
// actor still bound to a goroutine, shutdownConcurrency at a time. It then
// waits on running for any iteration still deleting its actor, and logs how
// many actors are left. All of it stops when ctx expires. Boomer has no per-VU
// stop hook, so a mid-run decrease in user count leaks actors until this runs.
func (r *sweperfRuntime) shutdown(ctx context.Context) {
	slog.Info("sweperf shutdown started")
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()
	r.cancelRun()

	waitCtx, cancelWait := context.WithTimeout(ctx, inflightWaitTimeout)
	defer cancelWait()
	cyclesDone := make(chan struct{})
	go func() {
		r.inflight.Wait()
		close(cyclesDone)
	}()
	select {
	case <-cyclesDone:
	case <-waitCtx.Done():
		slog.Warn("shutdown timed out waiting for in-flight iterations; sweeping without them")
	}

	var wg sync.WaitGroup
	r.users.Range(func(_, val any) bool {
		wg.Add(1)
		go func(u *sweperfUser) {
			defer wg.Done()
			r.teardown(ctx, u)
		}(val.(*sweperfUser))
		return true
	})
	wg.Wait()

	runningDone := make(chan struct{})
	go func() {
		r.running.Wait()
		close(runningDone)
	}()
	select {
	case <-runningDone:
	case <-ctx.Done():
		slog.Warn("shutdown ran out of time waiting for in-flight iterations")
	}
	slog.Info("sweperf shutdown finished",
		slog.Int64("actors_left", r.liveActors.Load()),
		slog.Int64("delete_retries", r.deleteRetries.Load()),
		slog.Int64("delete_failures", r.deleteFailures.Load()),
	)
}

// sweperfUser is one benchmark session: a single actor, the cycle plan it
// runs once, and its progress through that plan. Owned by one boomer goroutine,
// so its fields need no locking, except cleanedUp, which shutdown also claims.
type sweperfUser struct {
	cfg          *userclass.Config
	actorName    string
	templateName string
	// perTaskMetrics suffixes task-dependent rows with templateName when
	// sweperf_tasks configures more than one task.
	perTaskMetrics bool
	userClass      string
	chunks         []chunk
	cycleIndex     int
	// cleanedUp is claimed by whichever of the owning goroutine or shutdown
	// tears the actor down first, so the actor is deleted once.
	cleanedUp atomic.Bool
	// awake is set while the actor is still running from pollLiveness; the
	// next resume is then a no-op and its success samples are not recorded.
	awake bool
	// firstSuspended is set by cycle 1's successful suspend and cleared by
	// the next successful resume. Resumes while it is set get a row of their
	// own.
	firstSuspended bool
	// Container compute and per-cycle wall clock so far, and whether any cycle failed.
	loopCEL    time.Duration
	loopWall   time.Duration
	loopFailed bool
	// Facts for the task record (logTaskRecord).
	userID      int64         // boomer goroutine ID, unique per boomer process
	taskStart   time.Time     // when startUser began
	startupDur  time.Duration // CreateActor until the sandbox answered /status
	loopThink   time.Duration // think time between this task's cycles
	loopRetries int           // failed resumes, each of which retries its cycle
	// capacityRetries counts ResumeActor attempts refused for capacity and
	// retried within the budget.
	capacityRetries int
	// resumeMax is the slowest non-no-op resume: server time, or client wall
	// time including waits when the resume was retried.
	resumeMax time.Duration
	ttfeMax   time.Duration // slowest resume-to-ack; zero when no cycle after the no-op resume got an async ack
	failStep  string        // first failed step: resume, execute or suspend
	failCycle int           // cycle of failStep
}

// taskMetric returns the stats row name for a task-dependent metric. In a
// multi-task run it appends a space and the session's template name (e.g.
// "TaskCEL sweperf-django-11099"); single-task runs keep the bare name.
func (u *sweperfUser) taskMetric(name string) string {
	if !u.perTaskMetrics {
		return name
	}
	return name + " " + u.templateName
}

// ref is the control-plane reference to this user's actor.
func (u *sweperfUser) ref() *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: u.cfg.Atespace, Name: u.actorName}
}

// setActorRouting names the actor the atenet router should route this request
// to. The router selects the actor from this header alone, so the request's
// own Host stays the router's; a request without it is refused with a 404.
func (u *sweperfUser) setActorRouting(req *http.Request) {
	req.Header.Set(atenet.TargetActorHeader, u.cfg.Atespace+"/"+u.actorName)
}

// ensureAtespace creates the configured atespace, treating AlreadyExists as
// success so concurrent users racing the first creation all proceed.
func (u *sweperfUser) ensureAtespace(ctx context.Context) error {
	return u.tracedCall(ctx, "CreateAtespace", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.CreateAtespace(callCtx, &ateapi.CreateAtespaceRequest{
			Atespace: &ateapi.Atespace{
				Metadata: &ateapi.ResourceMetadata{
					Name: u.cfg.Atespace,
				},
			},
		}, grpc.Trailer(tr))
		if err == nil {
			return nil
		}
		if s, ok := status.FromError(err); ok && s.Code() == codes.AlreadyExists {
			return nil
		}
		return err
	})
}

// create registers the actor against its ActorTemplate. The actor is not yet
// running when this returns: the first request through the router starts it
// (see pollLiveness).
func (u *sweperfUser) create(ctx context.Context) error {
	return u.tracedCall(ctx, "CreateActor", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.CreateActor(callCtx, &ateapi.CreateActorRequest{
			Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: u.cfg.Atespace, Name: u.actorName},
				ActorTemplate: &ateapi.ObjectRef{Atespace: templateNS, Name: u.templateName},
			},
		}, grpc.Trailer(tr))
		return err
	})
}

// resumeOutcome holds the timing and retry counts of one cycle's resume.
type resumeOutcome struct {
	latency time.Duration // latency recorded on the last ResumeActor attempt
	total   time.Duration // wall time from first attempt to completion, including retry wait
	retries int           // number of retry attempts after the first (attempts - 1)
	ok      bool          // whether ResumeActor succeeded
	gaveUp  bool          // true when a capacity error left no budget for another backoff
}

// isCapacityError reports whether err indicates the fleet or control plane had
// no room for the actor right now (ResourceExhausted or Unavailable). It is the
// gRPC half of agentsession's isCapacityError (sweperf's resume is gRPC only).
func isCapacityError(err error) bool {
	switch status.Code(err) {
	case codes.ResourceExhausted, codes.Unavailable:
		return true
	}
	return false
}

// resume runs ResumeActor to wake the actor for the next cycle and, while it
// fails with a capacity error (ResourceExhausted or Unavailable) and the next
// attempt starts before sweperf_resume_retry_budget ends, backs off and
// retries. The loop stops once the next wait would pass the deadline, so
// retries can end up to one backoff (4s plus up to 10% jitter) early. Retried
// capacity refusals are recorded on ResumeActorRefused (grpc); only the final
// attempt is recorded on ResumeActor and ResumeActor_rtt. Full wall time is
// recorded on ResumeWithRetry, and capacity errors that stop for lack of
// remaining budget are recorded on ResumeRetryGiveUp. The resume after cycle
// 1's suspend is recorded on ResumeActorAfterFirstSuspend instead of
// ResumeActor.
func (u *sweperfUser) resume(ctx context.Context) resumeOutcome {
	// Cycle 1 resumes the actor CreateActor started, so the resume after
	// cycle 1's suspend is the first from the actor's own snapshot.
	name := "ResumeActor"
	if u.firstSuspended {
		name = "ResumeActorAfterFirstSuspend"
	}
	start := time.Now()
	budget := dynconfig.Get[knobs](u.cfg.Dyn).ResumeRetryBudget.Duration()
	deadline := start.Add(budget)
	var (
		latency time.Duration
		err     error
		retries int
		gaveUp  bool
	)
	delay := resumeRetryInitialBackoff
	for {
		var (
			clientLatency time.Duration
			source        string
		)
		latency, clientLatency, source, err = u.timedCall(ctx, name, func(callCtx context.Context, tr *metadata.MD) error {
			_, err := u.cfg.APIStub.ResumeActor(callCtx, &ateapi.ResumeActorRequest{
				Actor: u.ref(),
			}, grpc.Trailer(tr))
			return err
		})
		if err != nil && canceled(ctx) {
			return resumeOutcome{latency: latency, total: time.Since(start), retries: retries}
		}
		if err != nil && isCapacityError(err) && budget > 0 {
			wait := delay + time.Duration(mathrand.Float64()*resumeRetryJitterFraction*float64(delay))
			if time.Now().Add(wait).Before(deadline) {
				bmetrics.RecordFailure("grpc", resumeActorRefusedMetric, u.userClass, latency, err.Error())
				select {
				case <-time.After(wait):
				case <-ctx.Done():
					return resumeOutcome{latency: latency, total: time.Since(start), retries: retries}
				}
				retries++
				delay = nextResumeBackoff(delay)
				continue
			}
			gaveUp = true
		}
		u.recordRPC(name, latency, clientLatency, source, err, !u.awake)
		break
	}

	total := time.Since(start)
	if err == nil {
		u.firstSuspended = false
		if !u.awake {
			bmetrics.RecordSuccess(derivedMetricMethod, resumeWithRetryMetric, u.userClass, total, 0)
		}
		return resumeOutcome{latency: latency, total: total, retries: retries, ok: true}
	}
	if canceled(ctx) {
		return resumeOutcome{latency: latency, total: total, retries: retries}
	}
	bmetrics.RecordFailure(derivedMetricMethod, resumeWithRetryMetric, u.userClass, total, err.Error())
	if gaveUp {
		bmetrics.RecordFailure(derivedMetricMethod, resumeRetryGiveUpMetric, u.userClass, total, err.Error())
	}
	slog.Error("ResumeActor failed",
		slog.String("actor", u.actorName),
		slog.Int("retries", retries),
		slog.Bool("gave_up", gaveUp),
		slog.Duration("waited", total),
		slog.String("err", err.Error()))
	return resumeOutcome{latency: latency, total: total, retries: retries, gaveUp: gaveUp}
}

// suspend snapshots the actor and puts it to sleep, ending a cycle. It reports
// whether the suspend succeeded, like resume. By default (async lifecycle mode)
// the suspend is asynchronous and recorded as SuspendActorAsync; in sync
// lifecycle mode it is synchronous and recorded as SuspendActor. Cycle 1's
// suspend is recorded on the same row name plus FirstSuspend.
func (u *sweperfUser) suspend(ctx context.Context) bool {
	name, mode := "SuspendActorAsync", ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS
	if dynconfig.Get[knobs](u.cfg.Dyn).LifecycleMode == dynconfig.LifecycleModeSync {
		name, mode = "SuspendActor", ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS
	}
	row := name
	if u.cycleIndex == 0 {
		row += "FirstSuspend"
	}
	err := u.tracedCall(ctx, row, func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.SuspendActor(callCtx, &ateapi.SuspendActorRequest{
			Actor:   u.ref(),
			Options: &ateapi.SuspendOptions{Mode: mode},
		}, grpc.Trailer(tr))
		return err
	})
	if err != nil {
		slog.Error(name+" failed", slog.String("actor", u.actorName), slog.String("err", err.Error()))
		return false
	}
	u.firstSuspended = u.cycleIndex == 0
	return true
}

// deleteRPC sends DeleteActor. NotFound counts as success, so a retry after a
// timed-out attempt that did remove the actor does not fail.
func (u *sweperfUser) deleteRPC(ctx context.Context, tr *metadata.MD) error {
	_, err := u.cfg.APIStub.DeleteActor(ctx, &ateapi.DeleteActorRequest{
		Actor: u.ref(),
	}, grpc.Trailer(tr))
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// retryableDeleteError reports whether DeleteActor failed in a way a later
// attempt can get past: the server aborted it, the server was unavailable, or
// the call ran out of time.
func retryableDeleteError(err error) bool {
	switch status.Code(err) {
	case codes.Aborted, codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// deleteWithRetry deletes u's actor, each attempt bounded by teardownTimeout.
// It retries a retryable error with backoff until deleteRetryBudget or ctx
// runs out. Any other error is retried once, at once, and only when the first
// attempt returns it. An actor it gives up on is logged and counted as leaked.
// deleteActorRetryMetric describes how the attempts are recorded.
func (r *sweperfRuntime) deleteWithRetry(ctx context.Context, u *sweperfUser) error {
	ctx, cancel := context.WithTimeout(ctx, deleteRetryBudget)
	defer cancel()
	backoff := deleteRetryInitialBackoff
	start := time.Now()
	for attempt := 1; ; attempt++ {
		err := r.deleteOnce(ctx, u, attempt > 1)
		if err == nil {
			if attempt > 1 {
				bmetrics.RecordSuccess("grpc", deleteActorRetryMetric, u.userClass, time.Since(start), 0)
			}
			r.liveActors.Add(-1)
			return nil
		}
		retryable := retryableDeleteError(err)
		if ctx.Err() == nil && (retryable || attempt == 1) {
			slog.Warn("DeleteActor failed; retrying",
				slog.String("actor", u.actorName),
				slog.Int("attempt", attempt),
				slog.String("err", err.Error()),
			)
			if !retryable {
				r.deleteRetries.Add(1)
				continue
			}
			t := time.NewTimer(backoff)
			select {
			case <-t.C:
				backoff = min(2*backoff, deleteRetryMaxBackoff)
				r.deleteRetries.Add(1)
				continue
			case <-ctx.Done():
				t.Stop()
			}
		}
		r.deleteFailures.Add(1)
		bmetrics.RecordFailure("grpc", deleteActorGiveUpMetric, u.userClass, time.Since(start), err.Error())
		slog.Error("DeleteActor failed; the actor is leaked",
			slog.String("actor", u.actorName),
			slog.Int("attempts", attempt),
			slog.String("err", err.Error()),
		)
		return err
	}
}

// deleteOnce makes one DeleteActor attempt. The first attempt goes through
// tracedCall on DeleteActor. A failed retry records that attempt's latency in
// Prometheus only on DeleteActorRetry; deleteWithRetry records a successful
// retry with the total elapsed time from the first attempt. Once shutdown has
// begun, the attempt holds one of shutdownSlots.
func (r *sweperfRuntime) deleteOnce(ctx context.Context, u *sweperfUser, retry bool) error {
	r.mu.Lock()
	stopping := r.stopping
	r.mu.Unlock()
	if stopping {
		select {
		case r.shutdownSlots <- struct{}{}:
			defer func() { <-r.shutdownSlots }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(ctx, teardownTimeout)
	defer cancel()
	if !retry {
		return u.tracedCall(ctx, "DeleteActor", u.deleteRPC)
	}

	ctx, span := u.cfg.Tracer.Start(ctx, deleteActorRetryMetric)
	defer span.End()
	start := time.Now()
	var tr metadata.MD
	err := u.deleteRPC(ctx, &tr)
	if err != nil && !canceled(ctx) {
		latency, _ := boomerutil.ElapsedFromMD(tr, ateinterceptors.ServerElapsedTrailer, time.Since(start))
		bmetrics.RecordPromFailure("grpc", deleteActorRetryMetric, u.userClass, latency)
	}
	return err
}

// teardown releases u's actor and the worker it holds, and decrements the
// user gauge. Like retireUser, it sends no suspend before deleting. Safe to
// call more than once and from several goroutines: only the first call does
// anything.
func (r *sweperfRuntime) teardown(ctx context.Context, u *sweperfUser) {
	if !u.cleanedUp.CompareAndSwap(false, true) {
		return
	}
	_ = r.deleteWithRetry(ctx, u)
	bmetrics.UpdateUsers(u.userClass, -1)
}

// tracedCall runs one control-plane RPC under a span named name and records
// it as a locust stats row of the same name. It prefers the server-measured
// elapsed time from the response trailer over the client-observed latency, so
// the figure excludes the client's own queueing. The client figure goes out as
// a <name>_rtt row when the two differ.
func (u *sweperfUser) tracedCall(ctx context.Context, name string, do func(context.Context, *metadata.MD) error) error {
	_, err := u.tracedCallRecord(ctx, name, true, do)
	return err
}

// tracedCallRecord is tracedCall with optional success rows; failures are
// always recorded. It also returns the latency it records.
func (u *sweperfUser) tracedCallRecord(ctx context.Context, name string, recordSuccess bool, do func(context.Context, *metadata.MD) error) (time.Duration, error) {
	latency, clientLatency, source, err := u.timedCall(ctx, name, do)
	if err != nil && canceled(ctx) {
		return latency, err
	}
	u.recordRPC(name, latency, clientLatency, source, err, recordSuccess)
	return latency, err
}

// timedCall runs one control-plane RPC under a span named name and returns
// its latency (server-measured when the trailer has it, else client), the
// client latency, and whether latency is server- or client-measured. It
// records no stats rows. A call cut short by ctx returns the client latency.
func (u *sweperfUser) timedCall(ctx context.Context, name string, do func(context.Context, *metadata.MD) error) (latency, clientLatency time.Duration, source string, err error) {
	ctx, span := u.cfg.Tracer.Start(ctx, name)
	defer span.End()

	start := time.Now()
	var tr metadata.MD
	err = do(ctx, &tr)
	clientLatency = time.Since(start)
	if err != nil && canceled(ctx) {
		return clientLatency, clientLatency, boomerutil.SourceClient, err
	}

	latency, source = boomerutil.ElapsedFromMD(tr, ateinterceptors.ServerElapsedTrailer, clientLatency)
	if source == boomerutil.SourceServer {
		span.SetAttributes(attribute.Float64("server.elapsed_ms", boomerutil.MsFloat(latency)))
	}
	boomerutil.LogSampledTrace(span, name, latency, source, err)
	return latency, clientLatency, source, err
}

// recordRPC records one control-plane RPC as a locust stats row of the same
// name, plus a <name>_rtt row with the client latency when latency came from
// the server. Failures are always recorded; successes only if recordSuccess.
func (u *sweperfUser) recordRPC(name string, latency, clientLatency time.Duration, source string, err error, recordSuccess bool) {
	if source == boomerutil.SourceServer && (err != nil || recordSuccess) {
		u.recordClientRTT(name, clientLatency, err)
	}
	if err != nil {
		bmetrics.RecordFailure("grpc", name, u.userClass, latency, err.Error())
		return
	}
	if recordSuccess {
		bmetrics.RecordSuccess("grpc", name, u.userClass, latency, 0)
	}
}

// nextResumeBackoff doubles a capacity-retry backoff, up to
// resumeRetryMaxBackoff.
func nextResumeBackoff(d time.Duration) time.Duration {
	return min(d*2, resumeRetryMaxBackoff)
}

// recordClientRTT publishes the client wall clock for an RPC whose own row carries server time.
func (u *sweperfUser) recordClientRTT(name string, clientLatency time.Duration, err error) {
	if err != nil {
		bmetrics.RecordFailure("grpc", name+"_rtt", u.userClass, clientLatency, err.Error())
		return
	}
	bmetrics.RecordSuccess("grpc", name+"_rtt", u.userClass, clientLatency, 0)
}

// statusResponse is the /status liveness reply; Status is "up" once the
// in-sandbox server can serve.
type statusResponse struct {
	Status string `json:"status"`
}

// livenessTimeout bounds how long pollLiveness waits for a new actor.
const livenessTimeout = time.Minute

// pollLiveness waits for the actor's in-sandbox server to answer /status with
// "up", for up to livenessTimeout. The first request through the router is
// also what wakes a newly created actor, so this doubles as the implicit
// resume. It polls at the job-completion interval, since every task starts
// a fresh actor.
func (u *sweperfUser) pollLiveness(ctx context.Context) error {
	statusURL := u.cfg.RouterURL + "/status"
	retryInterval := pollInterval(u.cfg)
	deadline := time.Now().Add(livenessTimeout)

	for attempt := 0; time.Now().Before(deadline); attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL, nil)
		if err != nil {
			return err
		}
		u.setActorRouting(req)

		resp, err := u.cfg.HTTPClient.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				var statusResp statusResponse
				if err := json.Unmarshal(body, &statusResp); err == nil {
					if strings.EqualFold(statusResp.Status, "up") {
						slog.Info("Server is up and ready",
							slog.String("actor", u.actorName),
							slog.Int("attempt", attempt),
						)
						return nil
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
	return fmt.Errorf("failed to verify server liveness for actor %s", u.actorName)
}

// isDone reports whether every cycle of the trace has run.
func (u *sweperfUser) isDone() bool {
	return u.cycleIndex >= len(u.chunks)
}

// totalSteps is the number of trace steps the session's cycles cover. The
// chunks are contiguous from step 0, so it is the last chunk's end.
func (u *sweperfUser) totalSteps() int {
	if len(u.chunks) == 0 {
		return 0
	}
	return u.chunks[len(u.chunks)-1].end
}

// step runs one cycle: resume the actor, replay that cycle's slice of the
// trace, then suspend it again. The final cycle skips the suspend, since the
// actor is deleted straight after.
func (u *sweperfUser) step(ctx context.Context) {
	if u.cycleIndex >= len(u.chunks) {
		return
	}

	cycleNum := u.cycleIndex + 1
	chunk := u.chunks[u.cycleIndex]

	slog.Info("Starting sweperf cycle",
		slog.String("actor", u.actorName),
		slog.Int("cycle", cycleNum),
		slog.Int("start_step", chunk.start+1),
		slog.Int("end_step", chunk.end),
	)

	// 1. Resume actor
	noopResume := u.awake
	resumeStart := time.Now()
	// Summed per cycle so the between-cycle think time stays out of the total.
	defer func() { u.loopWall += time.Since(resumeStart) }()
	// A cycle cut short by shutdown returns without recording or advancing.
	res := u.resume(ctx)
	if !res.ok {
		if canceled(ctx) {
			return
		}
		u.loopFailed = true
		u.loopRetries++
		u.capacityRetries += res.retries
		u.noteFailure("resume", cycleNum)
		bmetrics.RecordFailure(derivedMetricMethod, u.taskMetric(resumeToFirstExecMetric), u.userClass,
			time.Since(resumeStart), "ResumeActor failed")
		slog.Error("ResumeActor failed in step",
			slog.String("actor", u.actorName),
			slog.Int("cycle", cycleNum),
			slog.Int("resume_retries", res.retries),
			slog.Bool("gave_up", res.gaveUp),
			slog.Float64("wall_ms", boomerutil.MsFloat(time.Since(resumeStart))),
		)
		return
	}
	resumeLatency := res.latency
	u.awake = false
	u.capacityRetries += res.retries
	if !noopResume {
		d := resumeLatency
		if res.retries > 0 {
			// Include the capacity-retry waits.
			d = res.total
		}
		u.resumeMax = max(u.resumeMax, d)
	}

	// 2. Execute step range chunk inside sandbox
	ackAt, execDur, err := u.execute(ctx, cycleNum, chunk.start, chunk.end)
	if err != nil && canceled(ctx) {
		return
	}
	cycleCEL := execDur
	if err != nil {
		u.loopFailed = true
		u.noteFailure("execute", cycleNum)
		cycleCEL = 0
		slog.Error("execute steps failed",
			slog.String("actor", u.actorName),
			slog.Int("cycle", cycleNum),
			slog.String("err", err.Error()),
		)
	} else {
		u.loopCEL += execDur
	}
	var ttfe time.Duration
	if !noopResume && !ackAt.IsZero() {
		ttfe = ackAt.Sub(resumeStart)
		u.ttfeMax = max(u.ttfeMax, ttfe)
	}
	// A no-op resume would record a near-zero sample; failures still count.
	if !noopResume || ackAt.IsZero() {
		u.recordResumeToFirstExec(resumeStart, ackAt, err)
	}
	u.recordCycleCEL(execDur, err)

	// 3. Suspend actor, unless this was the last cycle
	suspended := true
	if cycleNum < len(u.chunks) {
		if suspended = u.suspend(ctx); !suspended {
			if canceled(ctx) {
				return
			}
			u.loopFailed = true
			u.noteFailure("suspend", cycleNum)
		}
	}

	attrs := []any{
		slog.String("actor", u.actorName),
		slog.Int("cycle", cycleNum),
		slog.Float64("cel_ms", boomerutil.MsFloat(cycleCEL)),
		slog.Float64("wall_ms", boomerutil.MsFloat(time.Since(resumeStart))),
		slog.Bool("ok", err == nil && suspended),
	}
	// A no-op resume and a reply without an async ack have nothing to report.
	if !noopResume {
		attrs = append(attrs,
			slog.Float64("resume_ms", boomerutil.MsFloat(resumeLatency)),
			slog.Float64("resume_with_retry_ms", boomerutil.MsFloat(res.total)),
			slog.Int("resume_retries", res.retries),
		)
	}
	if ttfe > 0 {
		attrs = append(attrs, slog.Float64("ttfe_ms", boomerutil.MsFloat(ttfe)))
	}
	slog.Info("Completed sweperf cycle", attrs...)

	u.cycleIndex++
}

// errSyncExit marks a synchronous /execute reply whose command exited non-zero:
// the resume and HTTP routing succeeded, so it is not a ResumeToFirstExec failure.
var errSyncExit = errors.New("synchronous exec failed")

// recordResumeToFirstExec times the resume through to the sandbox accepting the
// chunk. A set ackAt is a success even when the chunk fails later, because the
// resume itself worked; a synchronous reply leaves ackAt zero and is skipped.
func (u *sweperfUser) recordResumeToFirstExec(resumeStart, ackAt time.Time, err error) {
	switch {
	case !ackAt.IsZero():
		bmetrics.RecordSuccess(derivedMetricMethod, u.taskMetric(resumeToFirstExecMetric), u.userClass,
			ackAt.Sub(resumeStart), 0)
	case errors.Is(err, errSyncExit):
		return
	case err != nil:
		bmetrics.RecordFailure(derivedMetricMethod, u.taskMetric(resumeToFirstExecMetric), u.userClass,
			time.Since(resumeStart), err.Error())
	}
}

// recordCycleCEL reports one chunk's in-container command time. A synchronous
// reply carries no duration, so there is nothing to record.
func (u *sweperfUser) recordCycleCEL(execDur time.Duration, err error) {
	switch {
	case err != nil:
		bmetrics.RecordFailure(derivedMetricMethod, u.taskMetric(cycleCELMetric), u.userClass, execDur, err.Error())
	case execDur > 0:
		bmetrics.RecordSuccess(derivedMetricMethod, u.taskMetric(cycleCELMetric), u.userClass, execDur, 0)
	}
}

// recordTaskMetrics reports the finished trajectory's container compute time
// and its wall clock, logs its task record, then resets the loop counters.
func (u *sweperfUser) recordTaskMetrics() {
	u.logTaskRecord()
	if u.loopFailed {
		bmetrics.RecordFailure(derivedMetricMethod, u.taskMetric(taskCELMetric), u.userClass,
			u.loopCEL, "cycle failure in trajectory")
		bmetrics.RecordFailure(derivedMetricMethod, u.taskMetric(taskWallClockMetric), u.userClass,
			u.loopWall, "cycle failure in trajectory")
	} else {
		bmetrics.RecordSuccess(derivedMetricMethod, u.taskMetric(taskCELMetric), u.userClass, u.loopCEL, 0)
		bmetrics.RecordSuccess(derivedMetricMethod, u.taskMetric(taskWallClockMetric), u.userClass, u.loopWall, 0)
	}
	u.loopCEL = 0
	u.loopWall = 0
	u.loopFailed = false
}

// logTaskRecord logs one line of facts about the finished task, so a separate
// script can decide whether it was good. Nothing here judges the task. The
// cycle and step counts are the ones startUser resolved for this task, so
// records from before and after a mid-run config change stay distinguishable.
func (u *sweperfUser) logTaskRecord() {
	attrs := []any{
		slog.Int("v", 1),
		slog.Int64("user", u.userID),
		slog.String("actor", u.actorName),
		slog.String("template", u.templateName),
		slog.Int("cycles", len(u.chunks)),
		slog.Int("steps", u.totalSteps()),
		slog.Time("task_start", u.taskStart),
		slog.Time("end", time.Now()),
		slog.Float64("startup_ms", boomerutil.MsFloat(u.startupDur)),
		slog.Float64("cel_ms", boomerutil.MsFloat(u.loopCEL)),
		slog.Float64("wall_ms", boomerutil.MsFloat(u.loopWall)),
		slog.Float64("think_ms", boomerutil.MsFloat(u.loopThink)),
		slog.Float64("resume_max_ms", boomerutil.MsFloat(u.resumeMax)),
		slog.Int("retries", u.loopRetries),
		slog.Int("capacity_retries", u.capacityRetries),
		slog.Bool("failed", u.loopFailed),
		slog.String("fail_step", u.failStep),
		slog.Int("fail_cycle", u.failCycle),
	}
	if u.ttfeMax > 0 {
		attrs = append(attrs, slog.Float64("ttfe_max_ms", boomerutil.MsFloat(u.ttfeMax)))
	}
	slog.Info("sweperf task record", attrs...)
}

// noteFailure keeps the task's first failed step and its cycle.
func (u *sweperfUser) noteFailure(step string, cycle int) {
	if u.failStep == "" {
		u.failStep, u.failCycle = step, cycle
	}
}

// executeRequest is the /execute body: the 1-based, inclusive range of trace
// steps to replay.
type executeRequest struct {
	StartStep int `json:"start_step"`
	EndStep   int `json:"end_step"`
}

// executeResponse is the /execute reply. A non-empty JobID means the server
// accepted the work and runs it asynchronously, leaving ExitCode unset until
// the job is polled; otherwise the run is already over and ExitCode, Stderr
// and Error describe how it went.
type executeResponse struct {
	JobID    string `json:"job_id"`
	Status   string `json:"status"`
	ExitCode int    `json:"exit_code"`
	Stderr   string `json:"stderr"`
	Error    string `json:"error"`
}

// jobStatusResponse is the /status?job_id= reply. ExitCode is a pointer
// because a job that has not finished reports none, which is distinct from an
// exit code of 0.
type jobStatusResponse struct {
	JobID    string `json:"job_id"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exit_code"`
	// ExecutionDurationMs is this chunk's in-container command time, not the trajectory's.
	ExecutionDurationMs float64 `json:"execution_duration_ms"`
	CompletedStep       int     `json:"completed_step"`
	Error               string  `json:"error"`
}

// pollJobCompletion polls /status every pollInterval, starting one interval after spawn, until the job ends,
// for at most 2 minutes including in-flight requests; errors on job failure, non-zero exit or timeout.
func (u *sweperfUser) pollJobCompletion(ctx context.Context, jobID string, cycleNum int) (time.Duration, error) {
	retryInterval := pollInterval(u.cfg)
	pollCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	for {
		select {
		case <-pollCtx.Done():
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			return 0, fmt.Errorf("timed out waiting for job %s to complete in cycle %d", jobID, cycleNum)
		case <-time.After(retryInterval):
		}

		url := fmt.Sprintf("%s/status?job_id=%s", u.cfg.RouterURL, jobID)
		req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, url, nil)
		if err != nil {
			return 0, err
		}
		u.setActorRouting(req)

		resp, err := u.cfg.HTTPClient.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				var jobResp jobStatusResponse
				if err := json.Unmarshal(body, &jobResp); err == nil {
					if strings.EqualFold(jobResp.Status, "COMPLETED") {
						if jobResp.ExitCode != nil && *jobResp.ExitCode != 0 {
							return 0, fmt.Errorf("cycle %d job %s failed with exit code %d", cycleNum, jobID, *jobResp.ExitCode)
						}
						return time.Duration(jobResp.ExecutionDurationMs * float64(time.Millisecond)), nil
					}
					if strings.EqualFold(jobResp.Status, "FAILED") {
						exitCode := -1
						if jobResp.ExitCode != nil {
							exitCode = *jobResp.ExitCode
						}
						return 0, fmt.Errorf("cycle %d job %s failed with exit code %d: %s", cycleNum, jobID, exitCode, jobResp.Error)
					}
				}
			}
		}
	}
}

// execute runs the trace steps of one cycle inside the actor's sandbox and
// times them as Workload_Cycle_<cycleNum>. The server may answer either way:
// a job ID means the run is asynchronous and pollJobCompletion waits it out,
// while an exit code alone means it already finished. The returned time is the
// instant an asynchronous job was accepted, or zero when none was, and the
// duration is the chunk's in-container command time, or zero when unreported.
func (u *sweperfUser) execute(ctx context.Context, cycleNum int, startIdx int, endIdx int) (time.Time, time.Duration, error) {
	metricName := u.taskMetric(fmt.Sprintf("Workload_Cycle_%d", cycleNum))

	reqPayload := executeRequest{
		StartStep: startIdx + 1,
		EndStep:   endIdx,
	}

	body, err := json.Marshal(reqPayload)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return time.Time{}, 0, err
	}

	var ackAt time.Time
	var execDur time.Duration
	_, err = u.httpJSONCall(ctx, metricName, "/execute", body, func(respBytes []byte) error {
		var resp executeResponse
		if err := json.Unmarshal(respBytes, &resp); err != nil {
			return fmt.Errorf("unmarshal executeResponse: %w", err)
		}
		if resp.JobID != "" {
			// A synchronous reply only lands after the chunk ran, so it is not an ack.
			ackAt = time.Now()
			var pollErr error
			execDur, pollErr = u.pollJobCompletion(ctx, resp.JobID, cycleNum)
			return pollErr
		}
		if resp.ExitCode != 0 {
			return fmt.Errorf("%w: cycle %d failed: exit code %d, stderr: %s", errSyncExit, cycleNum, resp.ExitCode, resp.Stderr)
		}
		return nil
	})
	return ackAt, execDur, err
}

// httpJSONCall posts body to route on the actor's in-sandbox server and
// records the result under metricName. validate inspects the response body and
// decides the outcome. A call canceled by shutdown records no failure.
func (u *sweperfUser) httpJSONCall(ctx context.Context, metricName, route string, body []byte, validate func([]byte) error) ([]byte, error) {
	ctx, span := u.cfg.Tracer.Start(ctx, metricName)
	defer span.End()
	recordFailure := func(latency time.Duration, msg string) {
		if !canceled(ctx) {
			bmetrics.RecordFailure("http", metricName, u.userClass, latency, msg)
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u.cfg.RouterURL+route, bytes.NewReader(body))
	if err != nil {
		recordFailure(0, err.Error())
		return nil, err
	}
	u.setActorRouting(httpReq)
	httpReq.Header.Set("Content-Type", "application/json")
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(httpReq.Header))

	start := time.Now()
	resp, err := u.cfg.HTTPClient.Do(httpReq)
	clientLatency := time.Since(start)
	if err != nil {
		recordFailure(clientLatency, err.Error())
		return nil, err
	}
	defer resp.Body.Close()

	respBody, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		recordFailure(clientLatency, readErr.Error())
		return nil, readErr
	}

	serverLatency, source := boomerutil.ElapsedFromHeader(resp.Header, ateinterceptors.ServerElapsedTrailer, clientLatency)
	if source == boomerutil.SourceServer {
		span.SetAttributes(attribute.Float64("server.elapsed_ms", boomerutil.MsFloat(serverLatency)))
	}

	if resp.StatusCode >= 400 {
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		boomerutil.LogSampledTrace(span, metricName, clientLatency, boomerutil.SourceClient, httpErr)
		recordFailure(clientLatency, httpErr.Error())
		return nil, httpErr
	}

	if validate != nil {
		if err := validate(respBody); err != nil {
			elapsed := time.Since(start)
			boomerutil.LogSampledTrace(span, metricName, elapsed, boomerutil.SourceClient, err)
			recordFailure(elapsed, err.Error())
			return nil, err
		}
	}

	totalLatency := time.Since(start)
	boomerutil.LogSampledTrace(span, metricName, totalLatency, boomerutil.SourceClient, nil)
	bmetrics.RecordSuccess("http", metricName, u.userClass, totalLatency, int64(len(respBody)))
	return respBody, nil
}
