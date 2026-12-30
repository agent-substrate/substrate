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

// Package storage implements the boomer-Go user class for external volume
// benchmarks (see benchmarking/locust/tests/storage.py).
package storage

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.ate.dev/substrate/internal/preview"
	ateenvv1alpha "go.ate.dev/substrate/internal/proto/ateenv/v1alpha"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	storageUserClass = "StorageUser"

	modeLifecycle = "lifecycle"
	modeDensity   = "density"

	defaultTemplate         = "glutton-storage"
	defaultTemplateAtespace = "benchmark-workloads"
	defaultActors           = 1
	defaultRepeat           = 30
	defaultCreateConc       = 20
	defaultSettle           = 15 * time.Second
	defaultCallTimeout      = 15 * time.Minute
	defaultMaxConflict      = 20
	defaultDensityStart     = 40
	defaultDensityStep      = 20
	defaultDensityMax       = 200
	cancelCleanupTimeout    = 20 * time.Second
)

type storageKnobs struct {
	dynconfig.Lifecycle
	Mode               string            `json:"storage_mode"`
	Template           string            `json:"storage_template"`
	TemplateAtespace   string            `json:"storage_template_atespace"`
	Actors             int               `json:"storage_actors"`
	Repeat             int               `json:"storage_repeat"`
	CreateConcurrency  int               `json:"storage_create_concurrency"`
	DeleteConcurrency  int               `json:"storage_delete_concurrency"`
	Settle             dynconfig.Seconds `json:"storage_settle"`
	CallTimeout        dynconfig.Seconds `json:"storage_call_timeout"`
	MaxConflictRetries int               `json:"storage_max_conflict_retries"`
	RetryContention    string            `json:"storage_retry_contention"`
	RetryNoRoom        string            `json:"storage_retry_no_room"`
	DensityStart       int               `json:"storage_density_start"`
	DensityStep        int               `json:"storage_density_step"`
	DensityMax         int               `json:"storage_density_max"`
	Preview            string            `json:"storage_preview"`
	Script             string            `json:"storage_script"`
	ScriptFile         string            `json:"storage_script_file"`
	Idle               dynconfig.Seconds `json:"storage_idle"`
	Env                string            `json:"storage_env"`
	AllowHTTP          string            `json:"storage_allow_http"`
}

func parseBoolFlag(name, v string, def bool) (bool, error) {
	if strings.TrimSpace(v) == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return false, fmt.Errorf("%s must be true or false, got %q", name, v)
	}
	return b, nil
}

// suspendConfig picks the SuspendActor durability mode and metric name.
// When --lifecycle-mode is unset, lifecycle mode defaults to async and script
// mode defaults to sync. Density mode does not suspend.
func suspendConfig(k storageKnobs) (ateapi.DurabilityMode, string) {
	mode := k.LifecycleMode
	if mode == "" {
		if k.Mode == modeScript {
			mode = dynconfig.LifecycleModeSync
		} else {
			mode = dynconfig.LifecycleModeAsync
		}
	}
	if mode == dynconfig.LifecycleModeSync {
		return ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, "SuspendActor"
	}
	return ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, "SuspendActorAsync"
}

var storageCodec = dynconfig.Typed[storageKnobs]{
	Defaults: storageKnobs{
		Mode:               modeLifecycle,
		Template:           defaultTemplate,
		TemplateAtespace:   defaultTemplateAtespace,
		Actors:             defaultActors,
		Repeat:             defaultRepeat,
		CreateConcurrency:  defaultCreateConc,
		Settle:             dynconfig.Seconds(defaultSettle),
		CallTimeout:        dynconfig.Seconds(defaultCallTimeout),
		MaxConflictRetries: defaultMaxConflict,
		RetryContention:    "false",
		RetryNoRoom:        "false",
		DensityStart:       defaultDensityStart,
		DensityStep:        defaultDensityStep,
		DensityMax:         defaultDensityMax,
		Preview:            "true",
		Idle:               dynconfig.Seconds(defaultIdle),
	},
	Validate: func(k storageKnobs) error {
		if err := k.Lifecycle.Validate(); err != nil {
			return err
		}
		if k.LifecycleMode == dynconfig.LifecycleModeNone {
			return fmt.Errorf("lifecycle_mode %q is not supported by storage", k.LifecycleMode)
		}
		if k.ResumeMode == dynconfig.ResumeModeImplicit {
			return fmt.Errorf("resume_mode %q is not supported by storage: it resumes with ResumeActor", k.ResumeMode)
		}
		switch k.Mode {
		case modeLifecycle, modeDensity, modeScript:
		default:
			return fmt.Errorf("storage_mode must be %q, %q, or %q, got %q", modeLifecycle, modeDensity, modeScript, k.Mode)
		}
		if strings.TrimSpace(k.Template) == "" {
			return fmt.Errorf("storage_template cannot be empty")
		}
		if strings.TrimSpace(k.TemplateAtespace) == "" {
			return fmt.Errorf("storage_template_atespace cannot be empty")
		}
		if k.Actors < 1 {
			return fmt.Errorf("storage_actors must be >= 1, got %d", k.Actors)
		}
		if k.Repeat < 1 {
			return fmt.Errorf("storage_repeat must be >= 1, got %d", k.Repeat)
		}
		if k.CreateConcurrency < 0 {
			return fmt.Errorf("storage_create_concurrency cannot be negative: %d", k.CreateConcurrency)
		}
		if k.DeleteConcurrency < 0 {
			return fmt.Errorf("storage_delete_concurrency cannot be negative: %d", k.DeleteConcurrency)
		}
		if k.Settle < 0 {
			return fmt.Errorf("storage_settle cannot be negative: %v", k.Settle.Duration())
		}
		if k.CallTimeout <= 0 {
			return fmt.Errorf("storage_call_timeout must be > 0: %v", k.CallTimeout.Duration())
		}
		if k.MaxConflictRetries < 0 {
			return fmt.Errorf("storage_max_conflict_retries cannot be negative: %d", k.MaxConflictRetries)
		}
		if _, err := parseBoolFlag("storage_retry_contention", k.RetryContention, false); err != nil {
			return err
		}
		if _, err := parseBoolFlag("storage_retry_no_room", k.RetryNoRoom, false); err != nil {
			return err
		}
		if _, err := parseBoolFlag("storage_preview", k.Preview, true); err != nil {
			return err
		}
		if k.DensityStart < 1 {
			return fmt.Errorf("storage_density_start must be >= 1, got %d", k.DensityStart)
		}
		if k.DensityStep < 1 {
			return fmt.Errorf("storage_density_step must be >= 1, got %d", k.DensityStep)
		}
		if k.DensityMax < k.DensityStart {
			return fmt.Errorf("storage_density_max (%d) must be >= storage_density_start (%d)", k.DensityMax, k.DensityStart)
		}
		if k.Idle < 0 {
			return fmt.Errorf("storage_idle cannot be negative: %v", k.Idle.Duration())
		}
		env, err := parseEnvCSV(k.Env)
		if err != nil {
			return err
		}
		if _, err := parseAllowHTTP(k.AllowHTTP); err != nil {
			return err
		}
		if k.Mode == modeScript {
			if _, err := loadScriptSteps(k.Script, k.ScriptFile); err != nil {
				return err
			}
			if err := validateBuiltinEnv(k.Script, k.ScriptFile, env); err != nil {
				return err
			}
		}
		return nil
	},
}

func init() {
	userclass.Add(userclass.Entry{
		Name:       "storage",
		LocustFile: "storage.py",
		UserClass:  storageUserClass,
		Config:     storageCodec,
		Init:       initStorage,
	})
}

func initStorage(cfg *userclass.Config) (taskFn func(), shutdown func(context.Context)) {
	if cfg.Tracer == nil {
		cfg.Tracer = otel.Tracer("substrate-boomer/storage")
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	rt := &storageRuntime{
		cfg:        cfg,
		runCtx:     runCtx,
		cancelRun:  cancelRun,
		actors:     make(map[string]struct{}),
		cleanupSem: make(chan struct{}, 1),
		recordSuccessFn: func(category, name string, latency time.Duration, respBytes int64) {
			bmetrics.RecordSuccess(category, name, storageUserClass, latency, respBytes)
		},
		recordFailureFn: func(category, name string, latency time.Duration, errMsg string) {
			bmetrics.RecordFailure(category, name, storageUserClass, latency, errMsg)
		},
	}
	return rt.iterate, rt.shutdown
}

type storageRuntime struct {
	cfg       *userclass.Config
	runCtx    context.Context
	cancelRun context.CancelFunc

	// runMu orders starting the one-shot run against shutdown() so wg.Add(1)
	// never races with wg.Wait().
	runMu    sync.Mutex
	started  bool
	stopping bool
	wg       sync.WaitGroup

	sleepFn           func(context.Context, time.Duration) error
	pollInterval      time.Duration
	dialProcessClient func() (ateenvv1alpha.ProcessServiceClient, io.Closer, error)
	recordSuccessFn   func(category, name string, latency time.Duration, respBytes int64)
	recordFailureFn   func(category, name string, latency time.Duration, errMsg string)

	actorMu sync.Mutex
	actors  map[string]struct{}

	// cleanupSem serializes cancel cleanup against shutdown's final delete pass
	// while letting shutdown respect its own context deadline.
	cleanupSem chan struct{}
}

func (r *storageRuntime) trackActor(name string) {
	r.actorMu.Lock()
	defer r.actorMu.Unlock()
	r.actors[name] = struct{}{}
}

func (r *storageRuntime) untrackActor(name string) {
	r.actorMu.Lock()
	defer r.actorMu.Unlock()
	delete(r.actors, name)
}

func (r *storageRuntime) trackedActors() []string {
	r.actorMu.Lock()
	defer r.actorMu.Unlock()
	names := make([]string, 0, len(r.actors))
	for name := range r.actors {
		names = append(names, name)
	}
	return names
}

func (r *storageRuntime) filterTracked(names []string) []string {
	r.actorMu.Lock()
	defer r.actorMu.Unlock()
	tracked := make([]string, 0, len(names))
	for _, name := range names {
		if _, ok := r.actors[name]; ok {
			tracked = append(tracked, name)
		}
	}
	return tracked
}

func (r *storageRuntime) recordSuccess(category, name string, latency time.Duration, respBytes int64) {
	if r.runCtx != nil && r.runCtx.Err() != nil {
		return
	}
	if r.recordSuccessFn != nil {
		r.recordSuccessFn(category, name, latency, respBytes)
	}
}

func (r *storageRuntime) recordFailure(category, name string, latency time.Duration, errMsg string) {
	if r.runCtx != nil && r.runCtx.Err() != nil {
		return
	}
	if r.recordFailureFn != nil {
		r.recordFailureFn(category, name, latency, errMsg)
	}
}

func (r *storageRuntime) tracer() trace.Tracer {
	if r.cfg.Tracer != nil {
		return r.cfg.Tracer
	}
	return otel.Tracer("substrate-boomer/storage")
}

func (r *storageRuntime) execTracedCall(ctx context.Context, name string, do func(context.Context, *metadata.MD) error) (trace.Span, time.Duration, error) {
	ctx, span := r.tracer().Start(ctx, name)
	defer span.End()

	start := time.Now()
	var tr metadata.MD
	err := do(ctx, &tr)
	latency := time.Since(start)

	if serverLatency, source := boomerutil.ElapsedFromMD(tr, ateinterceptors.ServerElapsedTrailer, 0); source == boomerutil.SourceServer {
		span.SetAttributes(attribute.Float64("server.elapsed_ms", boomerutil.MsFloat(serverLatency)))
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
	}
	return span, latency, err
}

func (r *storageRuntime) tracedCall(ctx context.Context, name string, do func(context.Context, *metadata.MD) error) (time.Duration, error) {
	span, latency, err := r.execTracedCall(ctx, name, do)
	boomerutil.LogSampledTrace(span, name, latency, boomerutil.SourceClient, err)
	return latency, err
}

func (r *storageRuntime) sleep(ctx context.Context, d time.Duration) error {
	if r.sleepFn != nil {
		return r.sleepFn(ctx, d)
	}
	return defaultSleep(ctx, d)
}

func (r *storageRuntime) tryStartRun() bool {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	if r.started || r.stopping {
		return false
	}
	r.started = true
	r.wg.Add(1)
	return true
}

func (r *storageRuntime) iterate() {
	if r.tryStartRun() {
		defer r.wg.Done()
		r.run(r.runCtx)
	}
	// Never returns: boomer calls Fn in a loop, and returning would spin on
	// the completed run (same pattern as glutton/spawn.go).
	select {}
}

func (r *storageRuntime) knobs() storageKnobs {
	if r.cfg.Dyn == nil {
		return storageCodec.Defaults
	}
	return dynconfig.Get[storageKnobs](r.cfg.Dyn)
}

func (r *storageRuntime) withPreview(ctx context.Context, usePreview bool) context.Context {
	if !usePreview {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, preview.Header, "true")
}

func (r *storageRuntime) run(ctx context.Context) {
	bmetrics.UpdateUsers(storageUserClass, 1)
	defer bmetrics.UpdateUsers(storageUserClass, -1)

	k := r.knobs()
	usePreview, _ := parseBoolFlag("storage_preview", k.Preview, true)
	retryContention, _ := parseBoolFlag("storage_retry_contention", k.RetryContention, false)
	retryNoRoom, _ := parseBoolFlag("storage_retry_no_room", k.RetryNoRoom, false)

	policy := retryPolicy{
		maxConflict: k.MaxConflictRetries,
		contention:  retryContention,
		noRoom:      retryNoRoom,
		sleep:       r.sleep,
	}

	runStart := time.Now()
	if err := r.ensureAtespace(ctx, policy, usePreview); err != nil {
		slog.Error("storage: failed to ensure atespace", slog.String("err", err.Error()))
		r.recordFailure("summary", "StorageRunDone", time.Since(runStart), err.Error())
		return
	}

	runID := uuid.NewString()[:8]
	var runErr error
	switch k.Mode {
	case modeLifecycle:
		runErr = r.runLifecycle(ctx, k, policy, usePreview, runID)
	case modeDensity:
		runErr = r.runDensity(ctx, k, policy, usePreview, runID)
	case modeScript:
		runErr = r.runScriptMode(ctx, k, policy, usePreview, runID)
	default:
		runErr = fmt.Errorf("unknown storage_mode %q", k.Mode)
	}

	if ctx.Err() != nil {
		return
	}
	if runErr != nil {
		r.recordFailure("summary", "StorageRunDone", time.Since(runStart), runErr.Error())
		return
	}
	r.recordSuccess("summary", "StorageRunDone", time.Since(runStart), 0)
}

func (r *storageRuntime) ensureAtespace(ctx context.Context, policy retryPolicy, usePreview bool) error {
	callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), 30*time.Second)
	defer cancel()
	_, err := r.tracedCall(callCtx, "CreateAtespace", func(tctx context.Context, tr *metadata.MD) error {
		return policy.do(tctx, false, func() error {
			*tr = nil
			_, err := r.cfg.APIStub.CreateAtespace(tctx, &ateapi.CreateAtespaceRequest{
				Atespace: &ateapi.Atespace{
					Metadata: &ateapi.ResourceMetadata{Name: r.cfg.Atespace},
				},
			}, grpc.Trailer(tr))
			if status.Code(err) == codes.AlreadyExists {
				return nil
			}
			return err
		})
	})
	return err
}

func (r *storageRuntime) cleanupActors(names []string, k storageKnobs, policy retryPolicy, usePreview bool) error {
	r.cleanupSem <- struct{}{}
	defer func() { <-r.cleanupSem }()
	tracked := r.filterTracked(names)
	if len(tracked) == 0 {
		return nil
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), cancelCleanupTimeout)
	defer cancel()
	return r.deleteBatch(cleanCtx, tracked, k, policy, usePreview)
}

func (r *storageRuntime) runLifecycle(ctx context.Context, k storageKnobs, policy retryPolicy, usePreview bool, runID string) error {
	var firstErr error
	for cycle := 0; cycle < k.Repeat; cycle++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		names := make([]string, k.Actors)
		for i := range names {
			names[i] = fmt.Sprintf("storage-%s-c%02d-%04d", runID, cycle, i)
		}

		created, err := r.createBatch(ctx, names, k, policy, usePreview)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if ctx.Err() != nil {
			_ = r.cleanupActors(names, k, policy, usePreview)
			return ctx.Err()
		}
		if len(created) == 0 {
			if err := r.deleteBatch(ctx, names, k, policy, usePreview); err != nil {
				if ctx.Err() != nil {
					_ = r.cleanupActors(names, k, policy, usePreview)
					return ctx.Err()
				}
				if firstErr == nil {
					firstErr = err
				}
			}
			continue
		}

		if err := r.sleep(ctx, k.Settle.Duration()); err != nil {
			_ = r.cleanupActors(names, k, policy, usePreview)
			return err
		}

		resumed, err := r.resumeBatch(ctx, created, "ResumeActorFirstResume", k, policy, usePreview)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if ctx.Err() != nil {
			_ = r.cleanupActors(names, k, policy, usePreview)
			return ctx.Err()
		}

		if len(resumed) > 0 {
			if err := r.sleep(ctx, k.Settle.Duration()); err != nil {
				_ = r.cleanupActors(names, k, policy, usePreview)
				return err
			}
			suspended, err := r.suspendBatch(ctx, resumed, k, policy, usePreview)
			if err != nil && firstErr == nil {
				firstErr = err
			}
			if ctx.Err() != nil {
				_ = r.cleanupActors(names, k, policy, usePreview)
				return ctx.Err()
			}
			if len(suspended) > 0 {
				if err := r.sleep(ctx, k.Settle.Duration()); err != nil {
					_ = r.cleanupActors(names, k, policy, usePreview)
					return err
				}
				if _, err := r.resumeBatch(ctx, suspended, "ResumeActor", k, policy, usePreview); err != nil && firstErr == nil {
					firstErr = err
				}
			}
		}

		if ctx.Err() != nil {
			_ = r.cleanupActors(names, k, policy, usePreview)
			return ctx.Err()
		}
		if err := r.sleep(ctx, k.Settle.Duration()); err != nil {
			_ = r.cleanupActors(names, k, policy, usePreview)
			return err
		}
		if err := r.deleteBatch(ctx, names, k, policy, usePreview); err != nil {
			if ctx.Err() != nil {
				_ = r.cleanupActors(names, k, policy, usePreview)
				return ctx.Err()
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (r *storageRuntime) runDensity(ctx context.Context, k storageKnobs, policy retryPolicy, usePreview bool, runID string) (retErr error) {
	var allNames []string
	maxReached := 0
	defer func() {
		slog.Info("storage density: finished", slog.Int("max_actors", maxReached))
		if len(allNames) == 0 {
			return
		}
		var err error
		if ctx.Err() != nil {
			err = r.cleanupActors(allNames, k, policy, usePreview)
		} else {
			err = r.deleteBatch(ctx, allNames, k, policy, usePreview)
			if err != nil && ctx.Err() != nil {
				err = r.cleanupActors(allNames, k, policy, usePreview)
			}
		}
		if err != nil && retErr == nil {
			retErr = err
		}
	}()

	total := 0
	target := k.DensityStart
	var stopErr error

	for total < k.DensityMax {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if target > k.DensityMax {
			target = k.DensityMax
		}
		add := target - total
		names := make([]string, add)
		for i := range names {
			names[i] = fmt.Sprintf("storage-%s-%04d", runID, total+i)
		}
		allNames = append(allNames, names...)

		stepStart := time.Now()
		created, createErr := r.createBatch(ctx, names, k, policy, usePreview)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if createErr != nil {
			stopErr = createErr
			slog.Info("storage density: stopping after CreateActor failure",
				slog.Int("target", target), slog.Int("created", len(created)), slog.String("err", createErr.Error()))
			break
		}

		resumed, resumeErr := r.resumeBatch(ctx, created, "ResumeActorFirstResume", k, policy, usePreview)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if resumeErr != nil || len(resumed) < len(created) {
			stopErr = resumeErr
			if stopErr == nil {
				stopErr = fmt.Errorf("only %d of %d actors resumed", len(resumed), len(created))
			}
			slog.Info("storage density: stopping after ResumeActorFirstResume failure",
				slog.Int("target", target), slog.Int("resumed", len(resumed)), slog.String("err", stopErr.Error()))
			break
		}

		total = target
		maxReached = total
		stepElapsed := time.Since(stepStart)
		slog.Info("storage density: step completed",
			slog.Int("actors", total), slog.Duration("elapsed", stepElapsed))
		r.recordSuccess("summary", "DensityStep", stepElapsed, 0)

		if total >= k.DensityMax {
			break
		}
		if err := r.sleep(ctx, k.Settle.Duration()); err != nil {
			return err
		}
		target += k.DensityStep
	}

	// Single summary row; average_content_size in Locust stats.csv carries
	// maxReached.
	r.recordSuccess("summary", "StorageDensityMaxActors", 0, int64(maxReached))
	if maxReached == 0 && stopErr != nil {
		return stopErr
	}
	return nil
}

func runConcurrent[T any](ctx context.Context, items []T, concurrency int, fn func(context.Context, T)) {
	if len(items) == 0 {
		return
	}
	workers := concurrency
	if workers <= 0 || workers > len(items) {
		workers = len(items)
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1)) - 1
				if idx >= len(items) || ctx.Err() != nil {
					return
				}
				fn(ctx, items[idx])
			}
		}()
	}
	wg.Wait()
}

func (r *storageRuntime) createBatch(ctx context.Context, names []string, k storageKnobs, policy retryPolicy, usePreview bool) ([]string, error) {
	var (
		mu       sync.Mutex
		created  []string
		firstErr error
	)
	runConcurrent(ctx, names, k.CreateConcurrency, func(ctx context.Context, name string) {
		// Track before calling CreateActor so an in-flight timeout or cancel
		// still cleans up an actor that landed on the server.
		r.trackActor(name)
		callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), k.CallTimeout.Duration())
		defer cancel()
		attempt := 0
		elapsed, err := r.tracedCall(callCtx, "CreateActor", func(tctx context.Context, tr *metadata.MD) error {
			return policy.do(tctx, false, func() error {
				*tr = nil
				attempt++
				_, err := r.cfg.APIStub.CreateActor(tctx, &ateapi.CreateActorRequest{
					Actor: &ateapi.Actor{
						Metadata:      &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: name},
						ActorTemplate: &ateapi.ObjectRef{Atespace: k.TemplateAtespace, Name: k.Template},
					},
				}, grpc.Trailer(tr))
				if attempt > 1 && status.Code(err) == codes.AlreadyExists {
					return nil
				}
				return err
			})
		})
		if err != nil {
			r.recordFailure("grpc", "CreateActor", elapsed, err.Error())
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return
		}
		r.recordSuccess("grpc", "CreateActor", elapsed, 0)
		mu.Lock()
		created = append(created, name)
		mu.Unlock()
	})
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return created, firstErr
}

func (r *storageRuntime) resumeBatch(ctx context.Context, names []string, metricName string, k storageKnobs, policy retryPolicy, usePreview bool) ([]string, error) {
	var (
		mu       sync.Mutex
		resumed  []string
		firstErr error
	)
	runConcurrent(ctx, names, k.CreateConcurrency, func(ctx context.Context, name string) {
		callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), k.CallTimeout.Duration())
		defer cancel()
		elapsed, err := r.tracedCall(callCtx, metricName, func(tctx context.Context, tr *metadata.MD) error {
			return policy.do(tctx, true, func() error {
				*tr = nil
				_, err := r.cfg.APIStub.ResumeActor(tctx, &ateapi.ResumeActorRequest{
					Actor: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
				}, grpc.Trailer(tr))
				return err
			})
		})
		if err != nil {
			if boomerutil.IsCrashed(err) {
				r.recordFailure("actor", "CrashCount", 0, "actor entered ACTOR_STATE_CRASHED")
				slog.Warn("storage actor crashed",
					slog.String("actor", name),
					slog.String("err", err.Error()))
			}
			r.recordFailure("grpc", metricName, elapsed, err.Error())
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return
		}
		r.recordSuccess("grpc", metricName, elapsed, 0)
		mu.Lock()
		resumed = append(resumed, name)
		mu.Unlock()
	})
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return resumed, firstErr
}

func (r *storageRuntime) suspendBatch(ctx context.Context, names []string, k storageKnobs, policy retryPolicy, usePreview bool) ([]string, error) {
	durability, metricName := suspendConfig(k)
	var (
		mu        sync.Mutex
		suspended []string
		firstErr  error
	)
	runConcurrent(ctx, names, k.CreateConcurrency, func(ctx context.Context, name string) {
		callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), k.CallTimeout.Duration())
		defer cancel()
		elapsed, err := r.tracedCall(callCtx, metricName, func(tctx context.Context, tr *metadata.MD) error {
			return policy.do(tctx, false, func() error {
				*tr = nil
				_, err := r.cfg.APIStub.SuspendActor(tctx, &ateapi.SuspendActorRequest{
					Actor: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
					Options: &ateapi.SuspendOptions{
						Mode: durability,
					},
				}, grpc.Trailer(tr))
				return err
			})
		})
		if err != nil {
			r.recordFailure("grpc", metricName, elapsed, err.Error())
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return
		}
		r.recordSuccess("grpc", metricName, elapsed, 0)
		mu.Lock()
		suspended = append(suspended, name)
		mu.Unlock()
	})
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return suspended, firstErr
}

func (r *storageRuntime) deleteBatch(ctx context.Context, names []string, k storageKnobs, policy retryPolicy, usePreview bool) error {
	var (
		mu       sync.Mutex
		firstErr error
	)
	runConcurrent(ctx, names, k.DeleteConcurrency, func(ctx context.Context, name string) {
		callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), k.CallTimeout.Duration())
		defer cancel()
		notFound := false
		span, elapsed, err := r.execTracedCall(callCtx, "DeleteActor", func(tctx context.Context, tr *metadata.MD) error {
			return policy.do(tctx, false, func() error {
				*tr = nil
				notFound = false
				_, err := r.cfg.APIStub.DeleteActor(tctx, &ateapi.DeleteActorRequest{
					Actor: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
				}, grpc.Trailer(tr))
				if status.Code(err) == codes.NotFound {
					notFound = true
					return nil
				}
				return err
			})
		})
		if err != nil {
			boomerutil.LogSampledTrace(span, "DeleteActor", elapsed, boomerutil.SourceClient, err)
			r.recordFailure("grpc", "DeleteActor", elapsed, err.Error())
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return
		}
		r.untrackActor(name)
		// Do not record NotFound as a DeleteActor latency sample or trace log;
		// actors whose CreateActor failed would otherwise inject fast ~1ms
		// samples.
		if !notFound {
			boomerutil.LogSampledTrace(span, "DeleteActor", elapsed, boomerutil.SourceClient, nil)
			r.recordSuccess("grpc", "DeleteActor", elapsed, 0)
		}
	})
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return firstErr
}

func (r *storageRuntime) shutdown(ctx context.Context) {
	r.runMu.Lock()
	r.stopping = true
	r.runMu.Unlock()

	r.cancelRun()

	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, max(time.Until(deadline)/2, 0))
		defer cancel()
	}
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-waitCtx.Done():
	}

	select {
	case r.cleanupSem <- struct{}{}:
		defer func() { <-r.cleanupSem }()
	case <-ctx.Done():
		if left := len(r.trackedActors()); left > 0 {
			slog.Warn("storage shutdown timed out waiting for cancel cleanup",
				slog.Int("actors_left", left),
				slog.Any("err", ctx.Err()),
			)
		}
		return
	}
	remaining := r.trackedActors()
	if len(remaining) == 0 {
		return
	}
	k := r.knobs()
	usePreview, _ := parseBoolFlag("storage_preview", k.Preview, true)
	policy := retryPolicy{maxConflict: k.MaxConflictRetries, sleep: r.sleep}
	if err := r.deleteBatch(ctx, remaining, k, policy, usePreview); err != nil {
		slog.Warn("storage shutdown cleanup incomplete",
			slog.Int("actors_left", len(r.trackedActors())),
			slog.Any("err", err),
		)
	}
}
